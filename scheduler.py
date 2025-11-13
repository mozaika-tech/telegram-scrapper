"""Scheduler for running scrapers on schedule."""

import asyncio
import logging
from typing import Dict, Any

import asyncpg

from framework import database
from framework.models import SourceType, RunStatus
from scrapers.registry import get_scraper


logger = logging.getLogger(__name__)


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
            messages_to_insert = []
            for msg in result.messages:
                messages_to_insert.append({
                    'external_id': msg.external_id,
                    'text': msg.text,
                    'posted_at': msg.posted_at,
                    'author': msg.author,
                    'metadata': msg.metadata
                })

            inserted_count = await database.insert_messages_to_outbox(
                pool, source_id, run_id, messages_to_insert
            )

            logger.info(
                f"Inserted {inserted_count} messages (fetched {result.fetched_count}, "
                f"{result.fetched_count - inserted_count} duplicates skipped)"
            )

            if result.cursor:
                await database.update_cursor(pool, source_id, result.cursor)

            await database.complete_run(
                pool, run_id, RunStatus.COMPLETED.value,
                inserted_count, None, result.source_meta
            )

            await database.update_source_last_scraped(pool, source_id)

            logger.info(
                f"Completed scrape run {run_id}: fetched {result.fetched_count} messages, "
                f"inserted {inserted_count} new messages"
            )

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
