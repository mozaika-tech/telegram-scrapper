"""Integration test fixtures with TestContainers."""

import os
import json
import pytest
from datetime import datetime, timezone
from typing import AsyncGenerator, Dict, Any
from pathlib import Path

import asyncpg
import boto3
from testcontainers.postgres import PostgresContainer
from testcontainers.localstack import LocalStackContainer


async def _init_connection(conn):
    """Initialize connection with JSONB codec."""
    await conn.set_type_codec(
        'jsonb',
        encoder=json.dumps,
        decoder=json.loads,
        schema='pg_catalog'
    )


@pytest.fixture(scope="session")
def postgres_container():
    """Start a PostgreSQL container for testing."""
    # Use a faster PostgreSQL image with optimized settings for tests
    with PostgresContainer(
        "postgres:15-alpine",
        driver=None
    ) as postgres:
        yield postgres


@pytest.fixture(scope="session")
def localstack_container():
    """Start a LocalStack container for SQS testing."""
    with LocalStackContainer(image="localstack/localstack:latest").with_services("sqs") as localstack:
        yield localstack


@pytest.fixture(scope="session")
def database_url(postgres_container) -> str:
    """Get database connection URL from container."""
    return postgres_container.get_connection_url().replace("psycopg2", "postgresql")


@pytest.fixture
async def db_pool(database_url: str) -> AsyncGenerator[asyncpg.Pool, None]:
    """Create a database pool and initialize schema."""
    pool = await asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=5,
        command_timeout=60,
        timeout=30,
        init=_init_connection
    )

    # Initialize schema
    schema_path = Path(__file__).parent.parent.parent / "schema.sql"
    with open(schema_path, 'r') as f:
        schema_sql = f.read()

    async with pool.acquire() as conn:
        # Drop all tables and types for clean schema creation
        await conn.execute("""
            DROP TABLE IF EXISTS outbox CASCADE;
            DROP TABLE IF EXISTS source_cursors CASCADE;
            DROP TABLE IF EXISTS scrape_runs CASCADE;
            DROP TABLE IF EXISTS scrape_schedules CASCADE;
            DROP TABLE IF EXISTS sources CASCADE;
            DROP TYPE IF EXISTS outbox_status_enum CASCADE;
            DROP TYPE IF EXISTS run_status_enum CASCADE;
            DROP TYPE IF EXISTS source_status_enum CASCADE;
            DROP TYPE IF EXISTS source_type_enum CASCADE;
        """)

        # Execute schema
        await conn.execute(schema_sql)

    yield pool
    await pool.close()


@pytest.fixture
async def sample_source(db_pool: asyncpg.Pool) -> Dict[str, Any]:
    """Create a sample Telegram source."""
    config = {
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

    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO sources (source_type, source_identifier, display_name, config)
            VALUES ('telegram', 'test-channel', 'Test Channel', $1)
            RETURNING id, source_type, source_identifier, display_name, config
        """, config)

        return dict(row)


@pytest.fixture
async def sample_schedule(db_pool: asyncpg.Pool, sample_source: Dict[str, Any]) -> Dict[str, Any]:
    """Create a sample schedule."""
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("""
            INSERT INTO scrape_schedules (source_id, interval_minutes, next_run_at)
            VALUES ($1, 60, NOW())
            RETURNING id, source_id, interval_minutes, enabled, next_run_at
        """, sample_source['id'])

        return dict(row)




@pytest.fixture(scope="session")
def sqs_client(localstack_container):
    """Create SQS client connected to LocalStack."""
    # Get LocalStack URL
    localstack_url = localstack_container.get_url()

    # Create SQS client
    client = boto3.client(
        'sqs',
        endpoint_url=localstack_url,
        region_name='us-east-1',
        aws_access_key_id='test',
        aws_secret_access_key='test'
    )

    return client


@pytest.fixture(scope="session")
def sqs_queue_url(sqs_client):
    """Create an SQS queue for testing."""
    queue_name = 'test-scraper-messages'

    # Create queue
    response = sqs_client.create_queue(QueueName=queue_name)
    queue_url = response['QueueUrl']

    # Set environment variable for tests
    os.environ['SQS_QUEUE_URL'] = queue_url

    yield queue_url

    # Cleanup
    try:
        sqs_client.delete_queue(QueueUrl=queue_url)
    except Exception:
        pass


@pytest.fixture
def localstack_endpoint(localstack_container):
    """Get LocalStack endpoint URL."""
    return localstack_container.get_url()
