"""Unit tests for database batch operations."""

import pytest
from unittest.mock import AsyncMock, MagicMock, call
from contextlib import asynccontextmanager
from framework.database import filter_unsent_messages, mark_messages_sent


class AsyncContextManagerMock:
    """Mock async context manager."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        return None


@pytest.mark.asyncio
async def test_filter_unsent_messages_all_new():
    """Test filtering when all messages are new (none sent)."""
    mock_pool = MagicMock()
    mock_conn = AsyncMock()
    mock_pool.acquire.return_value.__aenter__.return_value = mock_conn

    # No messages found in sent_messages table
    mock_conn.fetch.return_value = []

    messages = [
        {'external_id': 'msg1', 'text': 'Test 1'},
        {'external_id': 'msg2', 'text': 'Test 2'},
        {'external_id': 'msg3', 'text': 'Test 3'}
    ]

    result = await filter_unsent_messages(mock_pool, source_id=1, messages=messages)

    assert len(result) == 3
    assert result == messages


@pytest.mark.asyncio
async def test_filter_unsent_messages_some_sent():
    """Test filtering when some messages were already sent."""
    mock_pool = MagicMock()
    mock_conn = AsyncMock()
    mock_pool.acquire.return_value.__aenter__.return_value = mock_conn

    # msg1 and msg2 were already sent
    mock_conn.fetch.return_value = [
        {'external_id': 'msg1'},
        {'external_id': 'msg2'}
    ]

    messages = [
        {'external_id': 'msg1', 'text': 'Test 1'},
        {'external_id': 'msg2', 'text': 'Test 2'},
        {'external_id': 'msg3', 'text': 'Test 3'},
        {'external_id': 'msg4', 'text': 'Test 4'}
    ]

    result = await filter_unsent_messages(mock_pool, source_id=1, messages=messages)

    assert len(result) == 2
    assert result[0]['external_id'] == 'msg3'
    assert result[1]['external_id'] == 'msg4'


@pytest.mark.asyncio
async def test_filter_unsent_messages_all_sent():
    """Test filtering when all messages were already sent."""
    mock_pool = MagicMock()
    mock_conn = AsyncMock()
    mock_pool.acquire.return_value.__aenter__.return_value = mock_conn

    # All messages were already sent
    mock_conn.fetch.return_value = [
        {'external_id': 'msg1'},
        {'external_id': 'msg2'}
    ]

    messages = [
        {'external_id': 'msg1', 'text': 'Test 1'},
        {'external_id': 'msg2', 'text': 'Test 2'}
    ]

    result = await filter_unsent_messages(mock_pool, source_id=1, messages=messages)

    assert len(result) == 0


@pytest.mark.asyncio
async def test_filter_unsent_messages_empty_list():
    """Test filtering with empty message list."""
    mock_pool = MagicMock()

    result = await filter_unsent_messages(mock_pool, source_id=1, messages=[])

    assert len(result) == 0


@pytest.mark.asyncio
async def test_mark_messages_sent_batch():
    """Test batch marking of messages as sent."""
    mock_pool = MagicMock()
    mock_conn = AsyncMock()
    mock_pool.acquire.return_value.__aenter__.return_value = mock_conn

    # Mock transaction context manager
    mock_conn.transaction = MagicMock(return_value=AsyncContextManagerMock())

    external_ids = ['msg1', 'msg2', 'msg3', 'msg4', 'msg5']

    await mark_messages_sent(mock_pool, source_id=1, external_ids=external_ids)

    # Verify executemany was called with correct parameters
    mock_conn.executemany.assert_called_once()
    call_args = mock_conn.executemany.call_args

    # Check that the query was called
    assert 'INSERT INTO sent_messages' in call_args[0][0]

    # Check that all external_ids were included
    params = call_args[0][1]
    assert len(params) == 5
    assert params == [(1, 'msg1'), (1, 'msg2'), (1, 'msg3'), (1, 'msg4'), (1, 'msg5')]


@pytest.mark.asyncio
async def test_mark_messages_sent_empty_list():
    """Test marking with empty external_ids list."""
    mock_pool = MagicMock()
    mock_conn = AsyncMock()
    mock_pool.acquire.return_value.__aenter__.return_value = mock_conn

    await mark_messages_sent(mock_pool, source_id=1, external_ids=[])

    # Should not execute any query
    mock_conn.executemany.assert_not_called()


@pytest.mark.asyncio
async def test_mark_messages_sent_single_message():
    """Test marking a single message as sent."""
    mock_pool = MagicMock()
    mock_conn = AsyncMock()
    mock_pool.acquire.return_value.__aenter__.return_value = mock_conn

    # Mock transaction context manager
    mock_conn.transaction = MagicMock(return_value=AsyncContextManagerMock())

    external_ids = ['msg1']

    await mark_messages_sent(mock_pool, source_id=1, external_ids=external_ids)

    # Verify executemany was called
    mock_conn.executemany.assert_called_once()
    call_args = mock_conn.executemany.call_args
    params = call_args[0][1]
    assert params == [(1, 'msg1')]
