"""Unit tests for SQS client batch sending."""

import pytest
from unittest.mock import MagicMock, AsyncMock, patch
from framework.sqs import SQSClient, SQS_BATCH_SIZE


@pytest.mark.asyncio
async def test_send_messages_batch_success():
    """Test successful batch send of multiple messages."""
    # Mock SQS client
    mock_boto_client = MagicMock()
    mock_boto_client.send_message_batch.return_value = {
        'Successful': [
            {'Id': '0'},
            {'Id': '1'},
            {'Id': '2'}
        ]
    }

    with patch('framework.sqs.boto3.client', return_value=mock_boto_client):
        client = SQSClient(queue_url="https://test-queue.com", region="us-east-1")

        messages = [
            {'external_id': 'msg1', 'text': 'Test 1'},
            {'external_id': 'msg2', 'text': 'Test 2'},
            {'external_id': 'msg3', 'text': 'Test 3'}
        ]

        successful, failed = await client.send_messages_batch(messages)

        assert len(successful) == 3
        assert len(failed) == 0
        assert 'msg1' in successful
        assert 'msg2' in successful
        assert 'msg3' in successful


@pytest.mark.asyncio
async def test_send_messages_batch_partial_failure():
    """Test batch send with partial failures and retry."""
    mock_boto_client = MagicMock()

    # First attempt: one message fails
    # Second attempt: failed message succeeds
    call_count = [0]

    def mock_send_batch(QueueUrl, Entries):
        call_count[0] += 1
        if call_count[0] == 1:
            # First call - one fails
            return {
                'Successful': [{'Id': '0'}, {'Id': '1'}],
                'Failed': [{'Id': '2', 'Code': 'Error', 'Message': 'Temporary failure'}]
            }
        else:
            # Retry call - success
            return {
                'Successful': [{'Id': '2'}]
            }

    mock_boto_client.send_message_batch = mock_send_batch

    with patch('framework.sqs.boto3.client', return_value=mock_boto_client):
        client = SQSClient(queue_url="https://test-queue.com", region="us-east-1")

        messages = [
            {'external_id': 'msg1', 'text': 'Test 1'},
            {'external_id': 'msg2', 'text': 'Test 2'},
            {'external_id': 'msg3', 'text': 'Test 3'}
        ]

        successful, failed = await client.send_messages_batch(messages, max_retries=3)

        # All should succeed after retry
        assert len(successful) == 3
        assert len(failed) == 0


@pytest.mark.asyncio
async def test_send_messages_batch_max_retries_exhausted():
    """Test batch send when max retries are exhausted."""
    mock_boto_client = MagicMock()
    mock_boto_client.send_message_batch.return_value = {
        'Successful': [{'Id': '0'}],
        'Failed': [{'Id': '1', 'Code': 'Error', 'Message': 'Permanent failure'}]
    }

    with patch('framework.sqs.boto3.client', return_value=mock_boto_client):
        client = SQSClient(queue_url="https://test-queue.com", region="us-east-1")

        messages = [
            {'external_id': 'msg1', 'text': 'Test 1'},
            {'external_id': 'msg2', 'text': 'Test 2'}
        ]

        successful, failed = await client.send_messages_batch(messages, max_retries=2, base_delay=0.01)

        assert len(successful) == 1
        assert len(failed) == 1
        assert 'msg1' in successful
        assert 'msg2' in failed


@pytest.mark.asyncio
async def test_send_messages_batch_respects_10_message_limit():
    """Test that batch send splits messages into chunks of 10."""
    mock_boto_client = MagicMock()
    send_calls = []

    def track_send_batch(QueueUrl, Entries):
        send_calls.append(len(Entries))
        return {
            'Successful': [{'Id': str(i)} for i in range(len(Entries))]
        }

    mock_boto_client.send_message_batch = track_send_batch

    with patch('framework.sqs.boto3.client', return_value=mock_boto_client):
        client = SQSClient(queue_url="https://test-queue.com", region="us-east-1")

        # Create 25 messages (should be split into 3 batches: 10, 10, 5)
        messages = [
            {'external_id': f'msg{i}', 'text': f'Test {i}'}
            for i in range(25)
        ]

        successful, failed = await client.send_messages_batch(messages)

        # Verify it was split into 3 batches
        assert len(send_calls) == 3
        assert send_calls[0] == 10  # First batch
        assert send_calls[1] == 10  # Second batch
        assert send_calls[2] == 5   # Third batch

        # All should succeed
        assert len(successful) == 25
        assert len(failed) == 0


@pytest.mark.asyncio
async def test_send_messages_batch_empty_list():
    """Test batch send with empty message list."""
    mock_boto_client = MagicMock()

    with patch('framework.sqs.boto3.client', return_value=mock_boto_client):
        client = SQSClient(queue_url="https://test-queue.com", region="us-east-1")

        successful, failed = await client.send_messages_batch([])

        assert len(successful) == 0
        assert len(failed) == 0
        # Should not call SQS at all
        mock_boto_client.send_message_batch.assert_not_called()


@pytest.mark.asyncio
async def test_send_messages_batch_exception_handling():
    """Test batch send handles exceptions with retry."""
    mock_boto_client = MagicMock()

    call_count = [0]

    def mock_send_with_exception(QueueUrl, Entries):
        call_count[0] += 1
        if call_count[0] == 1:
            raise Exception("Network error")
        else:
            # Success on retry
            return {
                'Successful': [{'Id': str(i)} for i in range(len(Entries))]
            }

    mock_boto_client.send_message_batch = mock_send_with_exception

    with patch('framework.sqs.boto3.client', return_value=mock_boto_client):
        client = SQSClient(queue_url="https://test-queue.com", region="us-east-1")

        messages = [
            {'external_id': 'msg1', 'text': 'Test 1'},
            {'external_id': 'msg2', 'text': 'Test 2'}
        ]

        successful, failed = await client.send_messages_batch(messages, max_retries=3, base_delay=0.01)

        # Should succeed after retry
        assert len(successful) == 2
        assert len(failed) == 0
