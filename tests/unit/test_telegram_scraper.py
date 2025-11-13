"""Tests for Telegram scraper with mocked responses."""

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from telethon.tl.types import Message
from scrapers.telegram_scraper import TelegramScraper
from framework.models import SourceType


@pytest.fixture
def telegram_config():
    """Sample Telegram scraper configuration."""
    return {
        "telegram": {
            "channel_id": -1001234567890
        },
        "scrape_range": {
            "date_from": "2025-01-01T00:00:00Z",
            "date_to": "2025-01-31T23:59:59Z"
        },
        "filters": {
            "skip_forwarded": False,
            "min_text_length": 10
        }
    }


@pytest.fixture
def mock_telegram_messages():
    """Create mock Telegram message objects."""
    messages = []
    base_date = datetime(2025, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

    for i in range(3):
        # Use spec=Message so isinstance() checks pass
        msg = MagicMock(spec=Message)
        msg.id = 1000 + i
        msg.text = f"Test message {i + 1} with enough length"
        msg.date = base_date
        msg.post_author = "test_author" if i % 2 == 0 else None
        msg.views = 100 * (i + 1)
        msg.forwards = 10 * (i + 1)
        msg.forward = None
        msg.media = None
        messages.append(msg)

    return messages


def test_scraper_validates_config(telegram_config):
    """Test configuration validation."""
    scraper = TelegramScraper(source_id=1, config=telegram_config)
    assert scraper.validate_config() is True
    assert scraper.channel_id == -1001234567890


def test_scraper_rejects_invalid_config():
    """Test that invalid configuration is rejected."""
    # Missing channel_id
    invalid_config = {
        "telegram": {},
        "scrape_range": {"date_from": "2025-01-01"}
    }
    scraper = TelegramScraper(source_id=1, config=invalid_config)

    with pytest.raises(ValueError, match="channel_id"):
        scraper.validate_config()


def test_scraper_rejects_missing_scrape_range():
    """Test that missing scrape_range is rejected."""
    invalid_config = {
        "telegram": {"channel_id": -1001234567890}
        # Missing scrape_range
    }
    scraper = TelegramScraper(source_id=1, config=invalid_config)

    with pytest.raises(ValueError, match="scrape_range"):
        scraper.validate_config()


def test_scraper_rejects_invalid_date_range():
    """Test that invalid date range is rejected."""
    invalid_config = {
        "telegram": {"channel_id": -1001234567890},
        "scrape_range": {
            # Missing date_from
        }
    }
    scraper = TelegramScraper(source_id=1, config=invalid_config)

    with pytest.raises(ValueError, match="date_from"):
        scraper.validate_config()


def test_scraper_validates_batch_size():
    """Test that batch_size is properly validated."""
    # Valid batch_size
    valid_config = {
        "telegram": {"channel_id": -1001234567890},
        "scrape_range": {"date_from": "2025-01-01"},
        "rate_limiting": {"batch_size": 50}
    }
    scraper = TelegramScraper(source_id=1, config=valid_config)
    assert scraper.validate_config() is True
    assert scraper.batch_size == 50


def test_scraper_rejects_batch_size_too_large():
    """Test that batch_size > 100 is rejected."""
    invalid_config = {
        "telegram": {"channel_id": -1001234567890},
        "scrape_range": {"date_from": "2025-01-01"},
        "rate_limiting": {"batch_size": 150}
    }
    scraper = TelegramScraper(source_id=1, config=invalid_config)

    with pytest.raises(ValueError, match="batch_size must be between 1 and 100"):
        scraper.validate_config()


def test_scraper_rejects_batch_size_too_small():
    """Test that batch_size < 1 is rejected."""
    invalid_config = {
        "telegram": {"channel_id": -1001234567890},
        "scrape_range": {"date_from": "2025-01-01"},
        "rate_limiting": {"batch_size": 0}
    }
    scraper = TelegramScraper(source_id=1, config=invalid_config)

    with pytest.raises(ValueError, match="batch_size must be between 1 and 100"):
        scraper.validate_config()


def test_scraper_rejects_invalid_wait_time():
    """Test that wait_time < 1 is rejected."""
    invalid_config = {
        "telegram": {"channel_id": -1001234567890},
        "scrape_range": {"date_from": "2025-01-01"},
        "rate_limiting": {"wait_time": 0.5}
    }
    scraper = TelegramScraper(source_id=1, config=invalid_config)

    with pytest.raises(ValueError, match="wait_time must be >= 1 second"):
        scraper.validate_config()


def test_source_type():
    """Test that source_type returns TELEGRAM."""
    scraper = TelegramScraper(source_id=1, config={})
    assert scraper.source_type == SourceType.TELEGRAM


@pytest.mark.asyncio
async def test_scrape_with_mock(telegram_config, mock_telegram_messages):
    """Test scraping with mocked Telegram client."""
    scraper = TelegramScraper(source_id=1, config=telegram_config)
    scraper.validate_config()

    # Mock the Telegram client
    mock_client = AsyncMock()
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "Test Channel"
    mock_channel.username = "test_channel"

    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    # Mock iter_messages to return our mock messages
    async def mock_iter_messages(*args, **kwargs):
        for msg in mock_telegram_messages:
            yield msg

    mock_client.iter_messages = mock_iter_messages

    # Mock _find_message_id_by_date
    with patch.object(scraper, '_find_message_id_by_date', return_value=1000):
        scraper.client = mock_client

        # Execute scrape
        result = await scraper.scrape()

        # Verify results
        assert result.fetched_count == 3
        assert len(result.messages) == 3
        assert result.error is None

        # Verify message content
        assert result.messages[0].external_id == "1000"
        assert result.messages[0].text == "Test message 1 with enough length"
        assert result.messages[0].author == "test_author"

        # Verify cursor
        assert result.cursor['last_message_id'] == 1002
        assert 'last_message_date' in result.cursor

        # Verify metadata
        assert result.source_meta['channel_info']['id'] == -1001234567890
        assert result.source_meta['channel_info']['title'] == "Test Channel"


@pytest.mark.asyncio
async def test_scrape_with_cursor(telegram_config, mock_telegram_messages):
    """Test scraping with a cursor (resuming from last position)."""
    scraper = TelegramScraper(source_id=1, config=telegram_config)
    scraper.validate_config()

    # Mock client
    mock_client = AsyncMock()
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "Test Channel"
    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    # Only return messages after cursor (offset_id)
    async def mock_iter_messages(*args, **kwargs):
        offset_id = kwargs.get('offset_id', 0)
        for msg in mock_telegram_messages:
            if msg.id > offset_id:
                yield msg

    mock_client.iter_messages = mock_iter_messages
    scraper.client = mock_client

    # Scrape with cursor
    cursor = {"last_message_id": 1000, "last_message_date": "2025-01-15T12:00:00Z"}
    result = await scraper.scrape(cursor)

    # Should only get messages after ID 1000
    assert result.fetched_count == 2
    assert result.messages[0].external_id == "1001"


@pytest.mark.asyncio
async def test_scrape_with_filters(telegram_config, mock_telegram_messages):
    """Test that filters are applied correctly."""
    # Configure strict filter
    config = telegram_config.copy()
    config['filters']['min_text_length'] = 100  # Very high threshold

    scraper = TelegramScraper(source_id=1, config=config)
    scraper.validate_config()

    # Mock client
    mock_client = AsyncMock()
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "Test Channel"
    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    async def mock_iter_messages(*args, **kwargs):
        for msg in mock_telegram_messages:
            yield msg

    mock_client.iter_messages = mock_iter_messages

    # Mock _find_message_id_by_date
    with patch.object(scraper, '_find_message_id_by_date', return_value=1000):
        scraper.client = mock_client

        # Execute scrape
        result = await scraper.scrape()

        # All messages should be filtered out (text too short)
        assert result.fetched_count == 0
        assert len(result.messages) == 0


@pytest.mark.asyncio
async def test_scrape_skip_forwarded(telegram_config, mock_telegram_messages):
    """Test that forwarded messages are skipped when configured."""
    # Mark one message as forwarded
    mock_telegram_messages[1].forward = MagicMock()

    # Configure to skip forwarded
    config = telegram_config.copy()
    config['filters']['skip_forwarded'] = True

    scraper = TelegramScraper(source_id=1, config=config)
    scraper.validate_config()

    # Mock client
    mock_client = AsyncMock()
    mock_channel = MagicMock()
    mock_channel.id = -1001234567890
    mock_channel.title = "Test Channel"
    mock_client.get_entity = AsyncMock(return_value=mock_channel)

    async def mock_iter_messages(*args, **kwargs):
        for msg in mock_telegram_messages:
            yield msg

    mock_client.iter_messages = mock_iter_messages

    # Mock _find_message_id_by_date
    with patch.object(scraper, '_find_message_id_by_date', return_value=1000):
        scraper.client = mock_client

        # Execute scrape
        result = await scraper.scrape()

        # Should have 2 messages (1 forwarded was skipped)
        assert result.fetched_count == 2


@pytest.mark.asyncio
async def test_scrape_error_handling(telegram_config):
    """Test that errors are caught and returned in result."""
    scraper = TelegramScraper(source_id=1, config=telegram_config)
    scraper.validate_config()

    # Mock client that raises an error
    mock_client = AsyncMock()
    mock_client.get_entity = AsyncMock(side_effect=Exception("Channel not found"))
    scraper.client = mock_client

    # Execute scrape
    result = await scraper.scrape()

    # Should have error in result
    assert result.error is not None
    assert "Channel not found" in result.error
    assert result.fetched_count == 0
    assert len(result.messages) == 0


@pytest.mark.asyncio
async def test_cleanup(telegram_config):
    """Test that cleanup disconnects the client."""
    scraper = TelegramScraper(source_id=1, config=telegram_config)

    # Mock client
    mock_client = AsyncMock()
    mock_client.disconnect = AsyncMock()
    scraper.client = mock_client

    # Cleanup
    await scraper.cleanup()

    # Verify disconnect was called
    mock_client.disconnect.assert_called_once()
    assert scraper.client is None
