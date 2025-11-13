"""
Comprehensive end-to-end integration test.

Tests the complete flow:
1. Schedule triggers scraper
2. Scraper fetches messages from Telegram (mocked)
3. Messages are stored in outbox with status='pending'
4. Outbox processor sends messages to SQS
5. Messages are marked as 'sent'

Also tests:
- Idempotency (duplicate messages are skipped)
- Resumability (cursor management)
- Error handling and retries
"""

import json
import os
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from telethon.tl.types import Message

from scheduler import run_single_scrape
from outbox_processor import OutboxProcessor
from framework import database
from framework.models import RunStatus


@pytest.fixture
def mock_telegram_messages():
    """Create mock Telegram messages for testing."""
    messages = []
    base_date = datetime(2025, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

    for i in range(5):
        msg = MagicMock(spec=Message)
        msg.id = 5000 + i
        msg.text = f"E2E test message {i + 1} with sufficient content length"
        msg.date = base_date
        msg.post_author = f"author_{i}" if i % 2 == 0 else None
        msg.views = 100 * (i + 1)
        msg.forwards = 10 * (i + 1)
        msg.forward = None
        msg.media = None
        messages.append(msg)

    return messages


@pytest.fixture
def mock_telegram_client(mock_telegram_messages):
    """Mock Telegram client with test messages."""
    mock_client = AsyncMock()

    # Mock channel
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "E2E Test Channel"
    mock_channel.username = "e2e_test"
    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    # Mock message iteration
    async def mock_iter_messages(*args, **kwargs):
        offset_id = kwargs.get('offset_id', 0)
        for msg in mock_telegram_messages:
            if msg.id > offset_id:
                yield msg

    mock_client.iter_messages = mock_iter_messages
    mock_client.start = AsyncMock()
    mock_client.disconnect = AsyncMock()

    return mock_client


@pytest.mark.asyncio
async def test_complete_flow_scraper_to_sqs(
    db_pool,
    sample_source,
    sample_schedule,
    mock_telegram_client,
    sqs_client,
    sqs_queue_url,
    localstack_endpoint
):
    """
    Test complete flow: Schedule → Scraper → Database → Outbox → SQS.

    This is the primary integration test that verifies the entire system works together.
    """
    # === STEP 1: Prepare schedule data ===
    schedule_data = {
        'source_id': sample_source['id'],
        'schedule_id': sample_schedule['id'],
        'source_type': sample_source['source_type'],
        'source_identifier': sample_source['source_identifier'],
        'interval_minutes': sample_schedule['interval_minutes'],
        'config': sample_source['config']
    }

    # === STEP 2: Run scraper (mocked Telegram API) ===
    with patch.dict(os.environ, {'TELEGRAM_API_ID': '12345', 'TELEGRAM_API_HASH': 'test_hash'}):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_telegram_client

            with patch('scrapers.telegram_scraper.TelegramScraper._find_message_id_by_date', return_value=5000):
                await run_single_scrape(db_pool, schedule_data)

    # === STEP 3: Verify scraper results ===
    async with db_pool.acquire() as conn:
        # Check scrape run was created successfully
        run = await conn.fetchrow(
            "SELECT * FROM scrape_runs WHERE source_id = $1",
            sample_source['id']
        )
        assert run is not None
        assert run['status'] == RunStatus.COMPLETED.value
        assert run['fetched_count'] == 5

        # Check messages are in outbox with status='pending'
        outbox_entries = await conn.fetch(
            "SELECT * FROM outbox WHERE source_id = $1 ORDER BY external_id",
            sample_source['id']
        )
        assert len(outbox_entries) == 5
        assert all(entry['status'] == 'pending' for entry in outbox_entries)
        assert outbox_entries[0]['external_id'] == '5000'
        assert outbox_entries[0]['text'].startswith('E2E test message 1')

        # Check cursor was updated
        cursor = await database.get_cursor(db_pool, sample_source['id'])
        assert cursor is not None
        assert cursor['last_message_id'] == 5004

        # Check schedule was updated (next_run_at increased)
        schedule = await conn.fetchrow(
            "SELECT next_run_at FROM scrape_schedules WHERE id = $1",
            sample_schedule['id']
        )
        assert schedule['next_run_at'] > sample_schedule['next_run_at']

    # === STEP 4: Run outbox processor ===
    processor = OutboxProcessor(db_pool, sqs_queue_url, endpoint_url=localstack_endpoint)
    sent_count = await processor.process_batch(batch_size=10)

    assert sent_count == 5

    # === STEP 5: Verify messages are in SQS ===
    async def wait_for_sqs_messages(expected_count: int, timeout_seconds: int = 10):
        """Wait for messages to appear in SQS with timeout."""
        import asyncio
        import time

        start_time = time.time()
        messages = []

        while time.time() - start_time < timeout_seconds:
            response = sqs_client.receive_message(
                QueueUrl=sqs_queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=1
            )
            if 'Messages' in response:
                messages.extend(response['Messages'])
                if len(messages) >= expected_count:
                    return messages

            await asyncio.sleep(0.5)  # Small delay between retries

        return messages

    sqs_messages = await wait_for_sqs_messages(expected_count=5, timeout_seconds=10)
    assert len(sqs_messages) == 5, f"Expected 5 messages in SQS, got {len(sqs_messages)}"

    # Verify first message content
    first_message_body = json.loads(sqs_messages[0]['Body'])
    assert first_message_body['source_id'] == sample_source['id']
    assert first_message_body['external_id'] == '5000'
    assert first_message_body['text'].startswith('E2E test message 1')

    # === STEP 6: Verify outbox entries are marked as 'sent' ===
    async with db_pool.acquire() as conn:
        sent_entries = await conn.fetch(
            "SELECT * FROM outbox WHERE source_id = $1 AND status = 'sent'",
            sample_source['id']
        )
        assert len(sent_entries) == 5
        assert all(entry['sent_at'] is not None for entry in sent_entries)


@pytest.mark.asyncio
async def test_idempotency_duplicate_messages_skipped(
    db_pool,
    sample_source,
    sample_schedule,
    mock_telegram_client,
    sqs_client,
    sqs_queue_url
):
    """Test that running scraper twice doesn't create duplicate messages."""
    schedule_data = {
        'source_id': sample_source['id'],
        'schedule_id': sample_schedule['id'],
        'source_type': sample_source['source_type'],
        'source_identifier': sample_source['source_identifier'],
        'interval_minutes': sample_schedule['interval_minutes'],
        'config': sample_source['config']
    }

    # First scrape
    with patch.dict(os.environ, {'TELEGRAM_API_ID': '12345', 'TELEGRAM_API_HASH': 'test_hash'}):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_telegram_client

            with patch('scrapers.telegram_scraper.TelegramScraper._find_message_id_by_date', return_value=5000):
                await run_single_scrape(db_pool, schedule_data)

    # Reset cursor to force re-scraping
    await database.update_cursor(db_pool, sample_source['id'], {})

    # Second scrape (same messages)
    with patch.dict(os.environ, {'TELEGRAM_API_ID': '12345', 'TELEGRAM_API_HASH': 'test_hash'}):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_telegram_client

            with patch('scrapers.telegram_scraper.TelegramScraper._find_message_id_by_date', return_value=5000):
                await run_single_scrape(db_pool, schedule_data)

    # Verify only 5 messages in outbox (no duplicates)
    async with db_pool.acquire() as conn:
        outbox_count = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox WHERE source_id = $1",
            sample_source['id']
        )
        assert outbox_count == 5

        # But we should have 2 scrape runs
        run_count = await conn.fetchval(
            "SELECT COUNT(*) FROM scrape_runs WHERE source_id = $1",
            sample_source['id']
        )
        assert run_count == 2

        # Second run should have fetched_count=0 (all duplicates)
        second_run = await conn.fetchrow(
            "SELECT * FROM scrape_runs WHERE source_id = $1 ORDER BY started_at DESC LIMIT 1",
            sample_source['id']
        )
        assert second_run['fetched_count'] == 0


@pytest.mark.asyncio
async def test_resumability_cursor_management(
    db_pool,
    sample_source,
    sample_schedule,
    mock_telegram_messages
):
    """Test that scraper resumes from cursor (only fetches new messages)."""
    # Set up cursor pointing to middle of messages
    initial_cursor = {"last_message_id": 5002, "last_message_date": "2025-01-15T12:00:00Z"}
    await database.update_cursor(db_pool, sample_source['id'], initial_cursor)

    schedule_data = {
        'source_id': sample_source['id'],
        'schedule_id': sample_schedule['id'],
        'source_type': sample_source['source_type'],
        'source_identifier': sample_source['source_identifier'],
        'interval_minutes': sample_schedule['interval_minutes'],
        'config': sample_source['config']
    }

    # Create mock client that respects offset_id
    mock_client = AsyncMock()
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "Test Channel"
    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    async def mock_iter_messages(*args, **kwargs):
        offset_id = kwargs.get('offset_id', 0)
        for msg in mock_telegram_messages:
            if msg.id > offset_id:
                yield msg

    mock_client.iter_messages = mock_iter_messages
    mock_client.start = AsyncMock()
    mock_client.disconnect = AsyncMock()

    # Run scrape
    with patch.dict(os.environ, {'TELEGRAM_API_ID': '12345', 'TELEGRAM_API_HASH': 'test_hash'}):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_client

            await run_single_scrape(db_pool, schedule_data)

    # Verify only messages after cursor were fetched
    async with db_pool.acquire() as conn:
        outbox_entries = await conn.fetch(
            "SELECT * FROM outbox WHERE source_id = $1 ORDER BY external_id",
            sample_source['id']
        )
        # Should only have messages 5003 and 5004 (2 messages after cursor)
        assert len(outbox_entries) == 2
        assert outbox_entries[0]['external_id'] == '5003'
        assert outbox_entries[1]['external_id'] == '5004'


@pytest.mark.asyncio
async def test_error_handling_scraper_failure(
    db_pool,
    sample_source,
    sample_schedule
):
    """Test that scraper errors are logged and don't crash the system."""
    schedule_data = {
        'source_id': sample_source['id'],
        'schedule_id': sample_schedule['id'],
        'source_type': sample_source['source_type'],
        'source_identifier': sample_source['source_identifier'],
        'interval_minutes': sample_schedule['interval_minutes'],
        'config': sample_source['config']
    }

    # Mock client that raises error
    error_client = AsyncMock()
    error_client.start = AsyncMock()
    error_client.get_entity = AsyncMock(side_effect=Exception("Channel not accessible"))
    error_client.disconnect = AsyncMock()

    with patch.dict(os.environ, {'TELEGRAM_API_ID': '12345', 'TELEGRAM_API_HASH': 'test_hash'}):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = error_client

            # Should not raise - errors are handled
            await run_single_scrape(db_pool, schedule_data)

    # Verify run was marked as failed
    async with db_pool.acquire() as conn:
        run = await conn.fetchrow(
            "SELECT * FROM scrape_runs WHERE source_id = $1",
            sample_source['id']
        )
        assert run['status'] == RunStatus.FAILED.value
        assert 'Channel not accessible' in run['error_message']
        assert run['fetched_count'] == 0

        # Schedule should still be updated (prevents infinite loop)
        schedule = await conn.fetchrow(
            "SELECT next_run_at FROM scrape_schedules WHERE id = $1",
            sample_schedule['id']
        )
        assert schedule['next_run_at'] > sample_schedule['next_run_at']


@pytest.mark.asyncio
async def test_outbox_retry_on_sqs_failure(
    db_pool,
    sample_source,
    localstack_endpoint
):
    """Test that outbox processor retries failed SQS deliveries."""
    # Insert message directly to outbox
    now = datetime.now(timezone.utc)
    async with db_pool.acquire() as conn:
        run_id = await conn.fetchval("""
            INSERT INTO scrape_runs (source_id, source_type, source_identifier, status)
            VALUES ($1, 'telegram', 'test-channel', 'completed')
            RETURNING id
        """, sample_source['id'])

        await conn.execute("""
            INSERT INTO outbox (source_id, run_id, external_id, text, posted_at, status)
            VALUES ($1, $2, 'test-001', 'Test message', $3, 'pending')
        """, sample_source['id'], run_id, now)

    # Create processor with invalid queue URL (will fail)
    invalid_processor = OutboxProcessor(
        db_pool,
        "https://invalid-queue-url.example.com/000000000000/nonexistent",
        endpoint_url=localstack_endpoint
    )

    # First attempt - should fail
    sent_count = await invalid_processor.process_batch(batch_size=10)
    assert sent_count == 0

    # Verify message is marked as failed with retry count incremented
    async with db_pool.acquire() as conn:
        outbox_entry = await conn.fetchrow(
            "SELECT * FROM outbox WHERE source_id = $1",
            sample_source['id']
        )
        assert outbox_entry['status'] == 'failed'
        assert outbox_entry['retry_count'] == 1
        assert outbox_entry['last_error'] is not None

    # Subsequent attempts should increment retry_count
    sent_count = await invalid_processor.process_batch(batch_size=10)
    assert sent_count == 0

    async with db_pool.acquire() as conn:
        outbox_entry = await conn.fetchrow(
            "SELECT * FROM outbox WHERE source_id = $1",
            sample_source['id']
        )
        assert outbox_entry['retry_count'] == 2

    # After max_retries (default 3), message should not be retried
    sent_count = await invalid_processor.process_batch(batch_size=10)
    async with db_pool.acquire() as conn:
        outbox_entry = await conn.fetchrow(
            "SELECT * FROM outbox WHERE source_id = $1",
            sample_source['id']
        )
        assert outbox_entry['retry_count'] == 3

    # Next attempt should skip it (retry_count >= max_retries)
    sent_count = await invalid_processor.process_batch(batch_size=10)
    async with db_pool.acquire() as conn:
        outbox_entry = await conn.fetchrow(
            "SELECT * FROM outbox WHERE source_id = $1",
            sample_source['id']
        )
        assert outbox_entry['retry_count'] == 3  # Should not increment further
