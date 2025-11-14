"""SQS operations with retry logic."""

import asyncio
import json
import logging
import os
from typing import List, Dict, Any, Optional, Set
import boto3
from botocore.exceptions import ClientError


logger = logging.getLogger(__name__)

# SQS batch size limit
SQS_BATCH_SIZE = 10


class SQSClient:
    """SQS client with batch sending and exponential backoff retry."""

    def __init__(self, queue_url: Optional[str] = None, region: Optional[str] = None):
        """
        Initialize SQS client.

        Args:
            queue_url: SQS queue URL (defaults to SQS_QUEUE_URL env var)
            region: AWS region (defaults to AWS_REGION env var or 'us-east-1')
        """
        self.queue_url = queue_url or os.getenv("SQS_QUEUE_URL")
        if not self.queue_url:
            raise ValueError("SQS_QUEUE_URL must be provided or set in environment")

        region = region or os.getenv("AWS_REGION", "us-east-1")

        # Support LocalStack for testing
        endpoint_url = os.getenv("AWS_ENDPOINT_URL")

        # Configure boto3 client
        client_kwargs = {
            'region_name': region,
            'endpoint_url': endpoint_url
        }

        # For LocalStack, use dummy credentials if real ones aren't available
        if endpoint_url and not os.getenv("AWS_ACCESS_KEY_ID"):
            client_kwargs['aws_access_key_id'] = 'test'
            client_kwargs['aws_secret_access_key'] = 'test'

        self.client = boto3.client('sqs', **client_kwargs)

        logger.info(f"SQS client initialized: queue={self.queue_url}, region={region}")

    async def _send_batch_chunk(
        self,
        batch_chunk: List[Dict[str, Any]],
        max_retries: int = 3,
        base_delay: float = 1.0
    ) -> tuple[Set[str], Set[str]]:
        """
        Send a single batch chunk (up to 10 messages) to SQS with retry.

        Args:
            batch_chunk: List of up to 10 message dictionaries (must have 'external_id')
            max_retries: Maximum number of retry attempts
            base_delay: Base delay in seconds for exponential backoff

        Returns:
            Tuple of (successful_external_ids, failed_external_ids)
        """
        if not batch_chunk:
            return set(), set()

        # Prepare batch entries for SQS
        entries = []
        for idx, msg in enumerate(batch_chunk):
            entries.append({
                'Id': str(idx),
                'MessageBody': json.dumps(msg)
            })

        failed_ids = set()
        successful_ids = set()
        remaining_entries = entries.copy()

        for attempt in range(max_retries + 1):
            if not remaining_entries:
                break

            try:
                loop = asyncio.get_event_loop()
                response = await loop.run_in_executor(
                    None,
                    lambda: self.client.send_message_batch(
                        QueueUrl=self.queue_url,
                        Entries=remaining_entries
                    )
                )

                # Track successful sends
                if 'Successful' in response:
                    for entry in response['Successful']:
                        idx = int(entry['Id'])
                        external_id = batch_chunk[idx]['external_id']
                        successful_ids.add(external_id)

                # Handle failed sends
                if 'Failed' in response:
                    failed_entries = response['Failed']

                    if attempt < max_retries:
                        # Retry failed entries
                        retry_entries = []
                        for failed_entry in failed_entries:
                            idx = int(failed_entry['Id'])
                            retry_entries.append(remaining_entries[idx])

                        remaining_entries = retry_entries

                        if remaining_entries:
                            delay = base_delay * (2 ** attempt)
                            logger.warning(
                                f"Batch send: {len(failed_entries)} failed, retrying in {delay}s "
                                f"(attempt {attempt + 1}/{max_retries + 1})"
                            )
                            await asyncio.sleep(delay)
                    else:
                        # Max retries exhausted, mark as failed
                        for failed_entry in failed_entries:
                            idx = int(failed_entry['Id'])
                            external_id = batch_chunk[idx]['external_id']
                            failed_ids.add(external_id)
                            logger.error(
                                f"Message {external_id} failed after {max_retries + 1} attempts: "
                                f"{failed_entry.get('Code')} - {failed_entry.get('Message')}"
                            )
                        remaining_entries = []
                else:
                    # All successful
                    remaining_entries = []

            except Exception as e:
                if attempt < max_retries:
                    delay = base_delay * (2 ** attempt)
                    logger.warning(
                        f"Batch send exception (attempt {attempt + 1}/{max_retries + 1}): "
                        f"{str(e)}. Retrying in {delay}s..."
                    )
                    await asyncio.sleep(delay)
                else:
                    # Max retries exhausted, mark all remaining as failed
                    for entry in remaining_entries:
                        idx = int(entry['Id'])
                        external_id = batch_chunk[idx]['external_id']
                        failed_ids.add(external_id)
                    logger.error(f"Batch send failed after {max_retries + 1} attempts: {str(e)}")
                    remaining_entries = []

        return successful_ids, failed_ids

    async def send_messages_batch(
        self,
        messages: List[Dict[str, Any]],
        max_retries: int = 3,
        base_delay: float = 1.0
    ) -> tuple[List[str], List[str]]:
        """
        Send multiple messages to SQS in batches (respecting 10-message limit).
        Handles retries with exponential backoff for failed messages.

        Args:
            messages: List of message dictionaries (each must have 'external_id' field)
            max_retries: Maximum number of retry attempts per batch (default: 3)
            base_delay: Base delay in seconds for exponential backoff (default: 1.0)

        Returns:
            Tuple of (successful_external_ids, failed_external_ids)
        """
        if not messages:
            return [], []

        all_successful = []
        all_failed = []

        # Split messages into chunks of SQS_BATCH_SIZE (10)
        for i in range(0, len(messages), SQS_BATCH_SIZE):
            chunk = messages[i:i + SQS_BATCH_SIZE]
            successful_ids, failed_ids = await self._send_batch_chunk(
                chunk, max_retries, base_delay
            )
            all_successful.extend(successful_ids)
            all_failed.extend(failed_ids)

        logger.info(
            f"Batch send complete: {len(all_successful)} successful, {len(all_failed)} failed "
            f"out of {len(messages)} total"
        )

        return all_successful, all_failed
