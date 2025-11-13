"""Main entry point for the scraper framework."""

import asyncio
import logging
import os
import signal
from typing import Optional

from dotenv import load_dotenv

from framework.database import create_pool
from scheduler import run_scheduler
from outbox_processor import OutboxProcessor


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# Global pool for cleanup
pool: Optional[object] = None


async def shutdown(sig: signal.Signals) -> None:
    """Handle shutdown gracefully."""
    logger.info(f"Received exit signal {sig.name}...")

    # Close database pool
    global pool
    if pool:
        logger.info("Closing database pool...")
        await pool.close()

    # Cancel all running tasks
    tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    logger.info(f"Cancelling {len(tasks)} outstanding tasks")
    for task in tasks:
        task.cancel()

    await asyncio.gather(*tasks, return_exceptions=True)
    logger.info("Shutdown complete")


async def main() -> None:
    """Main application entry point."""
    global pool

    # Load environment variables
    load_dotenv()

    # Get required environment variables
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise ValueError("DATABASE_URL environment variable is required")

    # Validate Telegram credentials are present
    if not os.getenv("TELEGRAM_API_ID") or not os.getenv("TELEGRAM_API_HASH"):
        raise ValueError("TELEGRAM_API_ID and TELEGRAM_API_HASH are required")

    logger.info("Starting scraper framework...")
    logger.info(f"Database: {database_url.split('@')[-1]}")  # Log without credentials

    # Create database connection pool
    pool = await create_pool(database_url)
    logger.info("Database pool created")

    # Setup signal handlers for graceful shutdown
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(
            sig,
            lambda s=sig: asyncio.create_task(shutdown(s))
        )

    # Initialize outbox processor
    outbox_processor = OutboxProcessor(pool)

    # Start scheduler and outbox processor concurrently
    try:
        await asyncio.gather(
            run_scheduler(pool),
            outbox_processor.run_processor()
        )
    except asyncio.CancelledError:
        logger.info("Main tasks cancelled")
    except Exception as e:
        logger.exception("Fatal error in main tasks")
        raise


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    except Exception as e:
        logger.exception("Application failed")
        exit(1)
