"""Database operations for the scraper framework."""

import json
import asyncpg
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any


async def _init_connection(conn):
    """Initialize connection with JSONB codec."""
    await conn.set_type_codec(
        'jsonb',
        encoder=json.dumps,
        decoder=json.loads,
        schema='pg_catalog'
    )


async def create_pool(database_url: str) -> asyncpg.Pool:
    """
    Create a database connection pool.

    Args:
        database_url: PostgreSQL connection URL

    Returns:
        asyncpg connection pool
    """
    return await asyncpg.create_pool(
        database_url,
        min_size=2,
        max_size=10,
        init=_init_connection
    )


async def get_due_schedules(pool: asyncpg.Pool) -> List[Dict[str, Any]]:
    """
    Get all schedules that are due to run.

    Args:
        pool: Database connection pool

    Returns:
        List of schedule records with source information
    """
    query = """
        SELECT
            ss.id as schedule_id,
            ss.source_id,
            ss.interval_minutes,
            s.source_type,
            s.source_identifier,
            s.config
        FROM scrape_schedules ss
        JOIN sources s ON ss.source_id = s.id
        WHERE ss.enabled = true
          AND ss.next_run_at <= NOW()
          AND s.status = 'active'
        ORDER BY ss.next_run_at ASC
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(query)
        return [dict(row) for row in rows]


async def get_source_config(pool: asyncpg.Pool, source_id: int) -> Dict[str, Any]:
    """
    Get source configuration.

    Args:
        pool: Database connection pool
        source_id: Source ID

    Returns:
        Source configuration dictionary
    """
    query = """
        SELECT source_type, source_identifier, config
        FROM sources
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(query, source_id)
        if not row:
            raise ValueError(f"Source {source_id} not found")
        return dict(row)


async def get_cursor(pool: asyncpg.Pool, source_id: int) -> Optional[Dict[str, Any]]:
    """
    Get the resume cursor for a source.

    Args:
        pool: Database connection pool
        source_id: Source ID

    Returns:
        Cursor data dictionary or None if no cursor exists
    """
    query = "SELECT cursor_data FROM source_cursors WHERE source_id = $1"
    async with pool.acquire() as conn:
        row = await conn.fetchrow(query, source_id)
        return row['cursor_data'] if row else None


async def update_cursor(pool: asyncpg.Pool, source_id: int, cursor_data: Dict[str, Any]) -> None:
    """
    Update the resume cursor for a source.

    Args:
        pool: Database connection pool
        source_id: Source ID
        cursor_data: New cursor data
    """
    query = """
        INSERT INTO source_cursors (source_id, cursor_data, updated_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (source_id)
        DO UPDATE SET cursor_data = $2, updated_at = NOW()
    """
    async with pool.acquire() as conn:
        await conn.execute(query, source_id, cursor_data)


async def create_run(
    pool: asyncpg.Pool,
    source_id: int,
    schedule_id: Optional[int],
    source_type: str,
    source_identifier: str
) -> int:
    """
    Create a new scrape run record.

    Args:
        pool: Database connection pool
        source_id: Source ID
        schedule_id: Schedule ID (optional)
        source_type: Type of source
        source_identifier: Source identifier

    Returns:
        Created run ID
    """
    query = """
        INSERT INTO scrape_runs (
            source_id, schedule_id, source_type, source_identifier,
            started_at, status
        )
        VALUES ($1, $2, $3, $4, NOW(), 'running')
        RETURNING id
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(query, source_id, schedule_id, source_type, source_identifier)
        return row['id']


async def complete_run(
    pool: asyncpg.Pool,
    run_id: int,
    status: str,
    fetched_count: int,
    error_message: Optional[str],
    source_meta: Dict[str, Any]
) -> None:
    """
    Mark a scrape run as completed.

    Args:
        pool: Database connection pool
        run_id: Run ID
        status: Final status ('completed' or 'failed')
        fetched_count: Number of messages fetched
        error_message: Error message if failed
        source_meta: Metadata about the scrape
    """
    query = """
        UPDATE scrape_runs
        SET finished_at = NOW(),
            status = $2,
            fetched_count = $3,
            error_message = $4,
            source_meta = $5
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        await conn.execute(query, run_id, status, fetched_count, error_message, source_meta)


async def update_schedule_next_run(
    pool: asyncpg.Pool,
    schedule_id: int,
    interval_minutes: int
) -> None:
    """
    Update the next run time for a schedule.

    Args:
        pool: Database connection pool
        schedule_id: Schedule ID
        interval_minutes: Interval in minutes
    """
    query = """
        UPDATE scrape_schedules
        SET next_run_at = NOW() + ($2 || ' minutes')::INTERVAL
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        await conn.execute(query, schedule_id, str(interval_minutes))


async def update_source_last_scraped(pool: asyncpg.Pool, source_id: int) -> None:
    """
    Update the last_scraped_at timestamp for a source.

    Args:
        pool: Database connection pool
        source_id: Source ID
    """
    query = "UPDATE sources SET last_scraped_at = NOW() WHERE id = $1"
    async with pool.acquire() as conn:
        await conn.execute(query, source_id)


async def insert_messages_to_outbox(
    pool: asyncpg.Pool,
    source_id: int,
    run_id: int,
    messages: List[Dict[str, Any]]
) -> int:
    """
    Insert messages directly to outbox table with status='pending'.
    Uses ON CONFLICT to ensure idempotency (skip duplicates by external_id).

    Args:
        pool: Database connection pool
        source_id: Source ID
        run_id: Run ID
        messages: List of message dictionaries with keys:
                  external_id, text, posted_at, author, metadata

    Returns:
        Number of new messages inserted
    """
    if not messages:
        return 0

    async with pool.acquire() as conn:
        async with conn.transaction():
            inserted_count = 0

            for msg in messages:
                # Insert directly to outbox (ignore duplicates by source_id + external_id)
                query = """
                    INSERT INTO outbox (
                        source_id, run_id, external_id, text, posted_at, author, metadata, status
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending')
                    ON CONFLICT (source_id, external_id) DO NOTHING
                    RETURNING id
                """
                row = await conn.fetchrow(
                    query,
                    source_id,
                    run_id,
                    msg['external_id'],
                    msg['text'],
                    msg['posted_at'],
                    msg.get('author'),
                    msg.get('metadata', {})
                )

                if row:
                    inserted_count += 1

            return inserted_count


async def get_pending_outbox_messages(pool: asyncpg.Pool, limit: int = 100) -> List[Dict[str, Any]]:
    """
    Get pending outbox messages for SQS delivery.

    Args:
        pool: Database connection pool
        limit: Maximum number of messages to retrieve

    Returns:
        List of outbox records with message content
    """
    query = """
        SELECT
            id,
            source_id,
            external_id,
            text,
            posted_at,
            author,
            metadata,
            retry_count,
            max_retries
        FROM outbox
        WHERE status IN ('pending', 'failed')
          AND retry_count < max_retries
        ORDER BY created_at ASC
        LIMIT $1
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, limit)
        return [dict(row) for row in rows]


async def mark_outbox_processing(pool: asyncpg.Pool, outbox_id: int) -> None:
    """
    Mark an outbox entry as processing.

    Args:
        pool: Database connection pool
        outbox_id: Outbox entry ID
    """
    query = """
        UPDATE outbox
        SET status = 'processing', processed_at = NOW()
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        await conn.execute(query, outbox_id)


async def mark_outbox_sent(pool: asyncpg.Pool, outbox_id: int) -> None:
    """
    Mark an outbox entry as successfully sent to SQS.

    Args:
        pool: Database connection pool
        outbox_id: Outbox entry ID
    """
    query = """
        UPDATE outbox
        SET status = 'sent', sent_at = NOW()
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        await conn.execute(query, outbox_id)


async def mark_outbox_failed(pool: asyncpg.Pool, outbox_id: int, error_message: str) -> None:
    """
    Mark an outbox entry as failed and increment retry count.

    Args:
        pool: Database connection pool
        outbox_id: Outbox entry ID
        error_message: Error message
    """
    query = """
        UPDATE outbox
        SET status = 'failed',
            retry_count = retry_count + 1,
            last_error = $2,
            processed_at = NOW()
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        await conn.execute(query, outbox_id, error_message)
