"""Scheduler for running scrapers on schedule."""

import asyncio
import logging
from typing import Dict, Any, Optional

import asyncpg

from framework import database
from framework.models import SourceType, RunStatus
from framework.sqs import SQSClient
from scrapers.registry import get_scraper


logger = logging.getLogger(__name__)

# Global SQS client (initialized once)
_sqs_client: Optional[SQSClient] = None


def get_sqs_client() -> SQSClient:
    """Get or create the global SQS client."""
    global _sqs_client
    if _sqs_client is None:
        _sqs_client = SQSClient()
    return _sqs_client


async def run_single_scrape(
    pool: asyncpg.Pool,
    schedule: Dict[str, Any]
) -> None:
    """
    Run a single scrape operation.

    Args:
        pool: Database connection pool
        schedule: Schedule record with source information
    """
    source_id = schedule['source_id']
    schedule_id = schedule['schedule_id']
    source_type = schedule['source_type']
    source_identifier = schedule['source_identifier']
    interval_minutes = schedule['interval_minutes']
    config = schedule['config']

    run_id = None
    scraper = None

    try:
        run_id = await database.create_run(
            pool, source_id, schedule_id, source_type, source_identifier
        )
        logger.info(
            f"Started scrape run {run_id} for {source_type}:{source_identifier}"
        )

        cursor = await database.get_cursor(pool, source_id)
        if cursor:
            logger.info(f"Resuming from cursor: {cursor}")

        scraper_class = get_scraper(SourceType(source_type))
        scraper = scraper_class(source_id, config)

        scraper.validate_config()

        await scraper.initialize()

        result = await scraper.scrape(cursor)

        if result.error:
            logger.error(f"Scrape failed with error: {result.error}")
            await database.complete_run(
                pool, run_id, RunStatus.FAILED.value,
                result.fetched_count, result.error, result.source_meta
            )
        else:
            # Convert scraped messages to dictionary format
            messages_to_send = []
            for msg in result.messages:
                messages_to_send.append({
                    'source_id': source_id,
                    'run_id': run_id,
                    'external_id': msg.external_id,
                    'text': msg.text,
                    'posted_at': msg.posted_at.isoformat() if msg.posted_at else None,
                    'author': msg.author,
                    'metadata': msg.metadata
                })

            # Filter out messages already sent (deduplication)
            unsent_messages = await database.filter_unsent_messages(
                pool, source_id, messages_to_send
            )

            sent_count = 0
            failed_count = 0

            if unsent_messages:
                # Send messages to SQS in batch with retry
                sqs_client = get_sqs_client()
                successful_ids, failed_ids = await sqs_client.send_messages_batch(
                    unsent_messages,
                    max_retries=3,
                    base_delay=1.0
                )

                sent_count = len(successful_ids)
                failed_count = len(failed_ids)

                # Mark successfully sent messages in deduplication table
                if successful_ids:
                    await database.mark_messages_sent(pool, source_id, successful_ids)

                if failed_ids:
                    logger.error(
                        f"Failed to send {failed_count} messages to SQS after retries: "
                        f"{failed_ids}"
                    )

            duplicates_skipped = result.fetched_count - len(unsent_messages)

            logger.info(
                f"Sent {sent_count} messages to SQS, {failed_count} failed, "
                f"{duplicates_skipped} duplicates skipped "
                f"(fetched {result.fetched_count} total)"
            )

            if result.cursor:
                await database.update_cursor(pool, source_id, result.cursor)

            await database.complete_run(
                pool, run_id, RunStatus.COMPLETED.value,
                result.fetched_count, None, result.source_meta
            )

            await database.update_source_last_scraped(pool, source_id)

            logger.info(
                f"Completed scrape run {run_id}: fetched {result.fetched_count} messages, "
                f"sent {sent_count} to SQS"
            )

        # Check if date_range scraping is complete
        if result.is_complete:
            logger.info(
                f"Date-range scraping complete for {source_type}:{source_identifier}, "
                f"disabling schedule {schedule_id}"
            )
            await database.disable_schedule(pool, schedule_id)
        else:
            await database.update_schedule_next_run(pool, schedule_id, interval_minutes)

    except Exception as e:
        logger.exception(f"Error running scrape for {source_type}:{source_identifier}")

        if run_id:
            await database.complete_run(
                pool, run_id, RunStatus.FAILED.value, 0, str(e), {}
            )

        # Update schedule to prevent getting stuck on failing source
        try:
            await database.update_schedule_next_run(pool, schedule_id, interval_minutes)
        except Exception as schedule_error:
            logger.exception("Failed to update schedule next run time")

    finally:
        if scraper:
            try:
                await scraper.cleanup()
            except Exception as cleanup_error:
                logger.exception("Error during scraper cleanup")


async def run_scheduler(pool: asyncpg.Pool) -> None:
    """
    Main scheduler loop.

    Args:
        pool: Database connection pool
    """
    logger.info("Scheduler started")

    while True:
        try:
            schedules = await database.get_due_schedules(pool)

            if schedules:
                logger.info(f"Found {len(schedules)} schedules due to run")

                tasks = [run_single_scrape(pool, schedule) for schedule in schedules]
                await asyncio.gather(*tasks, return_exceptions=True)
            else:
                logger.debug("No schedules due to run")

        except Exception as e:
            logger.exception("Error in scheduler loop")

        await asyncio.sleep(30)
