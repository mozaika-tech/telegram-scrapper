"""Telegram scraper implementation."""

import os
import logging
from datetime import datetime, timezone
from typing import Optional, Dict, Any, List
from dateutil import parser as date_parser

from telethon import TelegramClient
from telethon.tl.types import Message
from telethon.errors.rpcerrorlist import FloodWaitError

from framework.base_scraper import BaseScraper
from framework.models import SourceType, ScrapeResult, ScrapedMessage

logger = logging.getLogger(__name__)


class TelegramScraper(BaseScraper):
    """Scraper for Telegram channels."""

    def __init__(self, source_id: int, config: Dict[str, Any]):
        super().__init__(source_id, config)
        self.client: Optional[TelegramClient] = None
        self.channel_id: Optional[int] = None

        rate_limiting = config.get("rate_limiting", {})
        self.wait_time = rate_limiting.get("wait_time", 2)
        self.batch_size = rate_limiting.get("batch_size", 100)

    @property
    def source_type(self) -> SourceType:
        return SourceType.TELEGRAM

    def validate_config(self) -> bool:
        """
        Validate Telegram-specific configuration.

        Expected config structure:
        {
            "telegram": {"channel_id": -1001234567890},
            "scrape_range": {
                "date_from": "2025-01-01",  # Required: starting date
                "date_to": "2025-01-31"  # Optional: ending date
            },
            "filters": {
                "skip_forwarded": false,  # Optional: skip forwarded messages (default: false)
                "min_text_length": 50  # Optional: minimum text length (default: 0)
            },
            "rate_limiting": {
                "wait_time": 2,  # Optional: seconds between requests (default: 2, min: 1)
                "batch_size": 100  # Optional: messages per batch (default: 100, max: 100)
            }
        }
        """
        if "telegram" not in self.config:
            raise ValueError("Missing 'telegram' in config")

        telegram_config = self.config["telegram"]
        if "channel_id" not in telegram_config:
            raise ValueError("Missing 'telegram.channel_id' in config")

        self.channel_id = telegram_config["channel_id"]
        if not isinstance(self.channel_id, int):
            raise ValueError("telegram.channel_id must be an integer")

        if "scrape_range" not in self.config:
            raise ValueError("Missing 'scrape_range' in config")

        scrape_range = self.config["scrape_range"]
        if "date_from" not in scrape_range:
            raise ValueError("Missing 'scrape_range.date_from' in config")

        try:
            date_parser.parse(scrape_range["date_from"])
            if "date_to" in scrape_range:
                date_parser.parse(scrape_range["date_to"])
        except Exception as e:
            raise ValueError(f"Invalid date format: {e}")

        if "rate_limiting" in self.config:
            rate_limiting = self.config["rate_limiting"]

            if "wait_time" in rate_limiting:
                wait_time = rate_limiting["wait_time"]
                if not isinstance(wait_time, (int, float)) or wait_time < 1:
                    raise ValueError("rate_limiting.wait_time must be >= 1 second")

            if "batch_size" in rate_limiting:
                batch_size = rate_limiting["batch_size"]
                if not isinstance(batch_size, int) or batch_size < 1 or batch_size > 100:
                    raise ValueError("rate_limiting.batch_size must be between 1 and 100 (Telegram API limit)")

        return True

    async def initialize(self) -> None:
        """Initialize Telegram client and authenticate."""
        api_id = os.getenv("TELEGRAM_API_ID")
        api_hash = os.getenv("TELEGRAM_API_HASH")
        session_name = os.getenv("TELEGRAM_SESSION_NAME", "scraper_session")

        if not api_id or not api_hash:
            raise ValueError("TELEGRAM_API_ID and TELEGRAM_API_HASH must be set")

        # Configure flood_sleep_threshold to auto-handle FloodWaitError
        # If wait time is <= 60 seconds, Telethon will automatically sleep
        # This prevents manual handling of most flood errors
        self.client = TelegramClient(
            session_name,
            int(api_id),
            api_hash,
            flood_sleep_threshold=60  # Auto-sleep for flood waits up to 60 seconds
        )
        await self.client.start()

    async def _find_message_id_by_date(self, channel, target_date: datetime) -> Optional[int]:
        """
        Find the message ID closest to the target date using binary search.

        Args:
            channel: Telegram channel entity
            target_date: The date to search for (timezone-aware)

        Returns:
            Message ID closest to and >= target_date, or None if not found
        """
        logger.info(f"Searching for message ID at date: {target_date.isoformat()}")

        try:
            newest_msg = None
            async for msg in self.client.iter_messages(channel, limit=1):
                newest_msg = msg
                break

            if not newest_msg:
                logger.warning("Channel has no messages")
                return None

            oldest_msg = None
            async for msg in self.client.iter_messages(channel, limit=1, reverse=True):
                oldest_msg = msg
                break

            if not oldest_msg:
                logger.warning("Could not find oldest message")
                return None

            oldest_date = oldest_msg.date
            newest_date = newest_msg.date
            if oldest_date.tzinfo is None:
                oldest_date = oldest_date.replace(tzinfo=timezone.utc)
            if newest_date.tzinfo is None:
                newest_date = newest_date.replace(tzinfo=timezone.utc)

            logger.info(f"Channel date range: {oldest_date.isoformat()} to {newest_date.isoformat()}")
            logger.info(f"Channel ID range: {oldest_msg.id} to {newest_msg.id}")

            if target_date < oldest_date:
                logger.info(f"Target date is before oldest message, starting from beginning")
                return oldest_msg.id

            if target_date > newest_date:
                logger.warning(f"Target date is after newest message, no messages to scrape")
                return None

            left_id = oldest_msg.id
            right_id = newest_msg.id
            result_id = None

            max_iterations = 50
            iteration = 0

            while left_id <= right_id and iteration < max_iterations:
                iteration += 1
                mid_id = (left_id + right_id) // 2

                logger.debug(f"Binary search iteration {iteration}: checking ID {mid_id} (range: {left_id}-{right_id})")

                try:
                    mid_msg = await self.client.get_messages(channel, ids=mid_id)

                    if not mid_msg or not hasattr(mid_msg, 'date'):
                        logger.debug(f"Message {mid_id} not found or invalid, adjusting search")
                        left_id = mid_id + 1
                        continue

                    mid_date = mid_msg.date
                    if mid_date.tzinfo is None:
                        mid_date = mid_date.replace(tzinfo=timezone.utc)

                    logger.debug(f"Message {mid_id} has date: {mid_date.isoformat()}")

                    if mid_date < target_date:
                        left_id = mid_id + 1
                    elif mid_date >= target_date:
                        result_id = mid_id
                        right_id = mid_id - 1

                except Exception as e:
                    logger.debug(f"Error fetching message {mid_id}: {e}")
                    left_id = mid_id + 1

            if result_id:
                logger.info(f"Found starting message ID: {result_id}")
                return result_id

            logger.info(f"Binary search completed, using ID: {left_id}")
            return left_id

        except Exception as e:
            logger.error(f"Error in binary search for date: {e}")
            return None

    async def scrape(self, cursor: Optional[Dict[str, Any]] = None) -> ScrapeResult:
        """
        Scrape messages from Telegram channel by date range.

        Args:
            cursor: Resume position with format:
                    {"last_message_id": int, "last_message_date": str}

        Returns:
            ScrapeResult with messages and metadata
        """
        if not self.client:
            raise RuntimeError("Client not initialized. Call initialize() first.")

        try:
            channel = await self.client.get_entity(self.channel_id)

            scrape_range = self.config["scrape_range"]

            date_to = None
            if "date_to" in scrape_range:
                date_to = date_parser.parse(scrape_range["date_to"])
                if date_to.tzinfo is None:
                    date_to = date_to.replace(tzinfo=timezone.utc)

            is_resuming = cursor and "last_message_id" in cursor

            if is_resuming:
                offset_id = cursor["last_message_id"]
                limit = self.batch_size

                if date_to:
                    cursor_date = date_parser.parse(cursor["last_message_date"])
                    if cursor_date.tzinfo is None:
                        cursor_date = cursor_date.replace(tzinfo=timezone.utc)

                    if cursor_date >= date_to:
                        return ScrapeResult(
                            fetched_count=0,
                            messages=[],
                            cursor=cursor,
                            source_meta={"message": "Scraping completed - reached date_to"},
                            error=None
                        )

                reverse = True

            else:
                date_from = date_parser.parse(scrape_range["date_from"])
                if date_from.tzinfo is None:
                    date_from = date_from.replace(tzinfo=timezone.utc)

                logger.info(f"Finding starting message ID for date: {date_from.isoformat()}")
                start_message_id = await self._find_message_id_by_date(channel, date_from)

                if start_message_id is None:
                    logger.warning("No messages found for the specified date range")
                    return ScrapeResult(
                        fetched_count=0,
                        messages=[],
                        cursor={},
                        source_meta={"message": "No messages found in date range"},
                        error=None
                    )

                offset_id = start_message_id - 1
                limit = self.batch_size
                reverse = True

            messages: List[Message] = []
            reached_date_to = False
            logger.info(f"Fetching messages with offset_id={offset_id}, reverse={reverse}, limit={limit}")

            async for message in self.client.iter_messages(
                channel,
                limit=limit,
                offset_id=offset_id,
                reverse=reverse,
                wait_time=self.wait_time
            ):
                if isinstance(message, Message) and message.text:
                    if date_to:
                        msg_date = message.date
                        if msg_date.tzinfo is None:
                            msg_date = msg_date.replace(tzinfo=timezone.utc)

                        if msg_date > date_to:
                            logger.info(f"Reached date_to, stopping at message {message.id}")
                            reached_date_to = True
                            break

                    messages.append(message)

            logger.info(f"Fetched {len(messages)} messages with text")

            filtered_messages = self._apply_filters(messages)

            scraped_messages = []
            for msg in filtered_messages:
                scraped_msg = ScrapedMessage(
                    external_id=str(msg.id),
                    text=msg.text,
                    posted_at=msg.date,
                    author=msg.post_author if msg.post_author else None,
                    metadata={
                        "message_id": msg.id,
                        "views": msg.views if msg.views else 0,
                        "forwards": msg.forwards if msg.forwards else 0,
                        "is_forwarded": msg.forward is not None,
                        "has_media": msg.media is not None,
                    }
                )
                scraped_messages.append(scraped_msg)

            # Create new cursor
            new_cursor = {}
            if filtered_messages:
                last_message = filtered_messages[-1]
                new_cursor = {
                    "last_message_id": last_message.id,
                    "last_message_date": last_message.date.isoformat()
                }
            elif is_resuming:
                # No new messages, but keep the cursor
                new_cursor = cursor

            # Prepare metadata
            source_meta = {
                "channel_info": {
                    "id": channel.id,
                    "title": getattr(channel, 'title', 'Unknown'),
                    "username": getattr(channel, 'username', None),
                },
                "message_range": {
                    "first_id": filtered_messages[0].id if filtered_messages else None,
                    "last_id": filtered_messages[-1].id if filtered_messages else None,
                    "first_date": filtered_messages[0].date.isoformat() if filtered_messages else None,
                    "last_date": filtered_messages[-1].date.isoformat() if filtered_messages else None,
                    "total_fetched": len(messages),
                    "after_filters": len(filtered_messages),
                },
                "scrape_config": {
                    "date_from": scrape_range["date_from"],
                    "date_to": scrape_range.get("date_to"),
                    "is_resuming": is_resuming,
                },
                "sample_messages": [
                    {
                        "id": msg.id,
                        "date": msg.date.isoformat(),
                        "text_preview": msg.text[:100] + "..." if len(msg.text) > 100 else msg.text
                    }
                    for msg in filtered_messages[:3]  # First 3 messages
                ]
            }

            # Determine if date_range scraping is complete
            is_complete = False
            if date_to and reached_date_to and len(messages) == 0:
                # Reached date_to and no more messages to process
                is_complete = True
                logger.info("Date range scraping complete - no more messages to fetch")

            return ScrapeResult(
                fetched_count=len(filtered_messages),
                messages=scraped_messages,
                cursor=new_cursor,
                source_meta=source_meta,
                error=None,
                is_complete=is_complete
            )

        except FloodWaitError as e:
            # FloodWaitError should be rare due to flood_sleep_threshold
            # But if we get one with a very long wait time, we report it
            error_msg = f"FloodWaitError: Must wait {e.seconds} seconds. " \
                       f"Consider increasing wait_time in config or running less frequently."
            return ScrapeResult(
                fetched_count=0,
                messages=[],
                cursor=cursor or {},
                source_meta={"flood_wait_seconds": e.seconds},
                error=error_msg
            )

        except Exception as e:
            return ScrapeResult(
                fetched_count=0,
                messages=[],
                cursor=cursor or {},
                source_meta={},
                error=str(e)
            )

    def _apply_filters(self, messages: List[Message]) -> List[Message]:
        """Apply configured filters to messages."""
        filters = self.config.get("filters", {})
        skip_forwarded = filters.get("skip_forwarded", False)
        min_text_length = filters.get("min_text_length", 0)

        filtered = []
        for msg in messages:
            # Skip forwarded messages if configured
            if skip_forwarded and msg.forward:
                continue

            # Skip messages below minimum text length
            if msg.text and len(msg.text) < min_text_length:
                continue

            filtered.append(msg)

        return filtered

    async def cleanup(self) -> None:
        """Disconnect Telegram client."""
        if self.client:
            await self.client.disconnect()
            self.client = None
