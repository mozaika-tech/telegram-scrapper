"""
Comprehensive end-to-end integration test.

Tests the complete flow:
1. Schedule triggers scraper
2. Scraper fetches messages from Telegram (mocked)
3. Messages are sent directly to SQS with retry logic
4. Messages are tracked in sent_messages table for deduplication

Also tests:
- Idempotency (duplicate messages are skipped)
- Resumability (cursor management)
- Error handling and retries
"""

import asyncio
import json
import os
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from telethon.tl.types import Message

from scheduler import run_single_scrape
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
    Test complete flow: Schedule → Scraper → SQS (direct send).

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

    # === STEP 2: Run scraper (mocked Telegram API) - sends directly to SQS ===
    with patch.dict(os.environ, {
        'TELEGRAM_API_ID': '12345',
        'TELEGRAM_API_HASH': 'test_hash',
        'SQS_QUEUE_URL': sqs_queue_url,
        'AWS_ENDPOINT_URL': localstack_endpoint
    }):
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

        # Check messages are tracked in sent_messages table
        sent_entries = await conn.fetch(
            "SELECT * FROM sent_messages WHERE source_id = $1 ORDER BY external_id",
            sample_source['id']
        )
        assert len(sent_entries) == 5
        assert sent_entries[0]['external_id'] == '5000'
        assert all(entry['sent_at'] is not None for entry in sent_entries)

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

    # === STEP 4: Verify messages are in SQS ===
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


@pytest.mark.asyncio
async def test_idempotency_duplicate_messages_skipped(
    db_pool,
    sample_source,
    sample_schedule,
    mock_telegram_client,
    sqs_client,
    sqs_queue_url,
    localstack_endpoint
):
    """Test that running scraper twice doesn't send duplicate messages."""
    schedule_data = {
        'source_id': sample_source['id'],
        'schedule_id': sample_schedule['id'],
        'source_type': sample_source['source_type'],
        'source_identifier': sample_source['source_identifier'],
        'interval_minutes': sample_schedule['interval_minutes'],
        'config': sample_source['config']
    }

    # First scrape
    with patch.dict(os.environ, {
        'TELEGRAM_API_ID': '12345',
        'TELEGRAM_API_HASH': 'test_hash',
        'SQS_QUEUE_URL': sqs_queue_url,
        'AWS_ENDPOINT_URL': localstack_endpoint
    }):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_telegram_client

            with patch('scrapers.telegram_scraper.TelegramScraper._find_message_id_by_date', return_value=5000):
                await run_single_scrape(db_pool, schedule_data)

    # Reset cursor to force re-scraping
    await database.update_cursor(db_pool, sample_source['id'], {})

    # Second scrape (same messages)
    with patch.dict(os.environ, {
        'TELEGRAM_API_ID': '12345',
        'TELEGRAM_API_HASH': 'test_hash',
        'SQS_QUEUE_URL': sqs_queue_url,
        'AWS_ENDPOINT_URL': localstack_endpoint
    }):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_telegram_client

            with patch('scrapers.telegram_scraper.TelegramScraper._find_message_id_by_date', return_value=5000):
                await run_single_scrape(db_pool, schedule_data)

    # Verify only 5 messages in sent_messages (no duplicates)
    async with db_pool.acquire() as conn:
        sent_count = await conn.fetchval(
            "SELECT COUNT(*) FROM sent_messages WHERE source_id = $1",
            sample_source['id']
        )
        assert sent_count == 5

        # But we should have 2 scrape runs
        run_count = await conn.fetchval(
            "SELECT COUNT(*) FROM scrape_runs WHERE source_id = $1",
            sample_source['id']
        )
        assert run_count == 2

        # Second run should have fetched_count=5 (scraped 5 messages from source)
        # but sent_count in sent_messages should still be 5 (duplicates filtered)
        second_run = await conn.fetchrow(
            "SELECT * FROM scrape_runs WHERE source_id = $1 ORDER BY started_at DESC LIMIT 1",
            sample_source['id']
        )
        assert second_run['fetched_count'] == 5  # Scraped 5 from Telegram
        assert second_run['status'] == 'completed'


@pytest.mark.asyncio
async def test_resumability_cursor_management(
    db_pool,
    sample_source,
    sample_schedule,
    mock_telegram_messages,
    sqs_queue_url,
    localstack_endpoint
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
    mock_channel.username = "test_channel"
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
    with patch.dict(os.environ, {
        'TELEGRAM_API_ID': '12345',
        'TELEGRAM_API_HASH': 'test_hash',
        'SQS_QUEUE_URL': sqs_queue_url,
        'AWS_ENDPOINT_URL': localstack_endpoint
    }):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_client

            await run_single_scrape(db_pool, schedule_data)

    # Verify only messages after cursor were sent
    async with db_pool.acquire() as conn:
        sent_entries = await conn.fetch(
            "SELECT * FROM sent_messages WHERE source_id = $1 ORDER BY external_id",
            sample_source['id']
        )
        # Should only have messages 5003 and 5004 (2 messages after cursor)
        assert len(sent_entries) == 2
        assert sent_entries[0]['external_id'] == '5003'
        assert sent_entries[1]['external_id'] == '5004'


@pytest.mark.asyncio
async def test_batch_sending_large_message_set(
    db_pool,
    sample_source,
    sample_schedule,
    sqs_client,
    sqs_queue_url,
    localstack_endpoint
):
    """Test batch sending with >10 messages to verify SQS batching."""
    # Create 25 mock messages to test batching (should be sent in 3 batches: 10+10+5)
    messages = []
    base_date = datetime(2025, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

    for i in range(25):
        msg = MagicMock(spec=Message)
        msg.id = 6000 + i
        msg.text = f"Batch test message {i + 1} with sufficient content length"
        msg.date = base_date
        msg.post_author = f"author_{i}" if i % 2 == 0 else None
        msg.views = 100 * (i + 1)
        msg.forwards = 10 * (i + 1)
        msg.forward = None
        msg.media = None
        messages.append(msg)

    # Create mock client
    mock_client = AsyncMock()
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "Batch Test Channel"
    mock_channel.username = "batch_test"
    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    async def mock_iter_messages(*args, **kwargs):
        for msg in messages:
            yield msg

    mock_client.iter_messages = mock_iter_messages
    mock_client.start = AsyncMock()
    mock_client.disconnect = AsyncMock()

    schedule_data = {
        'source_id': sample_source['id'],
        'schedule_id': sample_schedule['id'],
        'source_type': sample_source['source_type'],
        'source_identifier': sample_source['source_identifier'],
        'interval_minutes': sample_schedule['interval_minutes'],
        'config': sample_source['config']
    }

    # Run scrape
    with patch.dict(os.environ, {
        'TELEGRAM_API_ID': '12345',
        'TELEGRAM_API_HASH': 'test_hash',
        'SQS_QUEUE_URL': sqs_queue_url,
        'AWS_ENDPOINT_URL': localstack_endpoint
    }):
        with patch('scrapers.telegram_scraper.TelegramClient') as mock_telegram_class:
            mock_telegram_class.return_value = mock_client

            with patch('scrapers.telegram_scraper.TelegramScraper._find_message_id_by_date', return_value=6000):
                await run_single_scrape(db_pool, schedule_data)

    # Verify all 25 messages were sent
    async with db_pool.acquire() as conn:
        sent_count = await conn.fetchval(
            "SELECT COUNT(*) FROM sent_messages WHERE source_id = $1",
            sample_source['id']
        )
        assert sent_count == 25

        run = await conn.fetchrow(
            "SELECT * FROM scrape_runs WHERE source_id = $1",
            sample_source['id']
        )
        assert run['fetched_count'] == 25
        assert run['status'] == 'completed'

    # Verify messages in SQS (may take a moment)
    import time
    timeout = 10
    start = time.time()
    sqs_messages = []

    while time.time() - start < timeout:
        response = sqs_client.receive_message(
            QueueUrl=sqs_queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=1
        )
        if 'Messages' in response:
            sqs_messages.extend(response['Messages'])
            if len(sqs_messages) >= 25:
                break
        await asyncio.sleep(0.2)

    assert len(sqs_messages) >= 25, f"Expected at least 25 messages in SQS, got {len(sqs_messages)}"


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
