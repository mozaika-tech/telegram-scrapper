"""Outbox processor for sending messages to SQS."""

import asyncio
import json
import logging
import os
from typing import Optional

import asyncpg
import boto3
from botocore.exceptions import ClientError

from framework import database


logger = logging.getLogger(__name__)


class OutboxProcessor:
    """Processes outbox entries and sends them to SQS."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        sqs_queue_url: Optional[str] = None,
        endpoint_url: Optional[str] = None
    ):
        """
        Initialize the outbox processor.

        Args:
            pool: Database connection pool
            sqs_queue_url: SQS queue URL (optional, uses env var if not provided)
            endpoint_url: Custom endpoint URL for SQS (for testing with LocalStack)
        """
        self.pool = pool
        self.sqs_queue_url = sqs_queue_url or os.getenv("SQS_QUEUE_URL")
        self.sqs_client = None

        if self.sqs_queue_url:
            region = os.getenv("AWS_REGION", "us-east-1")

            client_params = {
                'service_name': 'sqs',
                'region_name': region
            }

            if endpoint_url:  # For LocalStack testing
                client_params['endpoint_url'] = endpoint_url
                client_params['aws_access_key_id'] = os.getenv("AWS_ACCESS_KEY_ID", "test")
                client_params['aws_secret_access_key'] = os.getenv("AWS_SECRET_ACCESS_KEY", "test")

            self.sqs_client = boto3.client(**client_params)
            logger.info(f"Initialized SQS client for region {region}")
        else:
            logger.warning("SQS_QUEUE_URL not configured, outbox messages will not be sent")

    async def process_batch(self, batch_size: int = 100) -> int:
        """
        Process a batch of outbox messages.

        Uses SELECT FOR UPDATE SKIP LOCKED to prevent concurrent processing.
        Each message is processed in a transaction: lock → send to SQS → update status.

        Args:
            batch_size: Number of messages to process in one batch

        Returns:
            Number of messages successfully sent
        """
        if not self.sqs_client or not self.sqs_queue_url:
            logger.debug("SQS not configured, skipping outbox processing")
            return 0

        # Get pending messages with row-level locks (FOR UPDATE SKIP LOCKED)
        # This prevents concurrent processors from working on the same messages
        async with self.pool.acquire() as conn:
            outbox_messages = await conn.fetch("""
                SELECT id, source_id, external_id, text, posted_at, author, metadata, retry_count, max_retries
                FROM outbox
                WHERE status IN ('pending', 'failed')
                  AND retry_count < max_retries
                ORDER BY created_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            """, batch_size)

        if not outbox_messages:
            return 0

        logger.info(f"Processing {len(outbox_messages)} outbox messages")
        sent_count = 0

        for outbox_msg in outbox_messages:
            outbox_id = outbox_msg['id']

            payload = {
                'id': outbox_id,
                'source_id': outbox_msg['source_id'],
                'external_id': outbox_msg['external_id'],
                'text': outbox_msg['text'],
                'posted_at': outbox_msg['posted_at'].isoformat() if outbox_msg['posted_at'] else None,
                'author': outbox_msg.get('author'),
                'metadata': outbox_msg.get('metadata', {})
            }

            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    try:
                        await conn.execute(
                            "UPDATE outbox SET status = 'processing', processed_at = NOW() WHERE id = $1",
                            outbox_id
                        )

                        response = self.sqs_client.send_message(
                            QueueUrl=self.sqs_queue_url,
                            MessageBody=json.dumps(payload),
                            MessageAttributes={
                                'source_id': {
                                    'StringValue': str(payload['source_id']),
                                    'DataType': 'String'
                                },
                                'external_id': {
                                    'StringValue': str(payload['external_id']),
                                    'DataType': 'String'
                                }
                            }
                        )

                        await conn.execute(
                            "UPDATE outbox SET status = 'sent', sent_at = NOW() WHERE id = $1",
                            outbox_id
                        )
                        sent_count += 1

                        logger.debug(
                            f"Sent message {payload['external_id']} to SQS "
                            f"(MessageId: {response['MessageId']})"
                        )

                    except ClientError as e:
                        error_msg = f"SQS error: {e.response['Error']['Message']}"
                        logger.error(f"Failed to send outbox {outbox_id}: {error_msg}")
                        await conn.execute(
                            """UPDATE outbox
                               SET status = 'failed', retry_count = retry_count + 1,
                                   last_error = $2, processed_at = NOW()
                               WHERE id = $1""",
                            outbox_id, error_msg
                        )

                    except Exception as e:
                        error_msg = str(e)
                        logger.exception(f"Unexpected error processing outbox {outbox_id}")
                        await conn.execute(
                            """UPDATE outbox
                               SET status = 'failed', retry_count = retry_count + 1,
                                   last_error = $2, processed_at = NOW()
                               WHERE id = $1""",
                            outbox_id, error_msg
                        )

        if sent_count > 0:
            logger.info(f"Successfully sent {sent_count}/{len(outbox_messages)} messages to SQS")

        return sent_count

    async def run_processor(self, interval_seconds: int = 10) -> None:
        """
        Run the outbox processor in a loop.

        Args:
            interval_seconds: Interval between processing runs
        """
        logger.info("Outbox processor started")

        while True:
            try:
                await self.process_batch()
            except Exception as e:
                logger.exception("Error in outbox processor loop")

            await asyncio.sleep(interval_seconds)
