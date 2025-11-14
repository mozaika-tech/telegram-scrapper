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


async def disable_schedule(pool: asyncpg.Pool, schedule_id: int) -> None:
    """
    Disable a schedule (stops it from running).

    Args:
        pool: Database connection pool
        schedule_id: Schedule ID
    """
    query = """
        UPDATE scrape_schedules
        SET enabled = false
        WHERE id = $1
    """
    async with pool.acquire() as conn:
        await conn.execute(query, schedule_id)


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


async def filter_unsent_messages(
    pool: asyncpg.Pool,
    source_id: int,
    messages: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """
    Filter messages to only include those not yet sent to SQS.
    Uses sent_messages table for deduplication.

    Args:
        pool: Database connection pool
        source_id: Source ID
        messages: List of message dictionaries with 'external_id' key

    Returns:
        List of messages that haven't been sent yet
    """
    if not messages:
        return []

    external_ids = [msg['external_id'] for msg in messages]

    query = """
        SELECT external_id
        FROM sent_messages
        WHERE source_id = $1 AND external_id = ANY($2::text[])
    """

    async with pool.acquire() as conn:
        rows = await conn.fetch(query, source_id, external_ids)
        sent_ids = {row['external_id'] for row in rows}

        return [msg for msg in messages if msg['external_id'] not in sent_ids]


async def mark_messages_sent(
    pool: asyncpg.Pool,
    source_id: int,
    external_ids: List[str]
) -> None:
    """
    Mark messages as sent in the deduplication table using batch insert.

    Args:
        pool: Database connection pool
        source_id: Source ID
        external_ids: List of external message IDs
    """
    if not external_ids:
        return

    query = """
        INSERT INTO sent_messages (source_id, external_id, sent_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (source_id, external_id) DO NOTHING
    """

    async with pool.acquire() as conn:
        async with conn.transaction():
            # Use executemany for batch insert (more efficient than loop)
            await conn.executemany(
                query,
                [(source_id, external_id) for external_id in external_ids]
            )

