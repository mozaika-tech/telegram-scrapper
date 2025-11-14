"""Data models for the scraper framework."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional, List, Dict, Any


class SourceType(str, Enum):
    """Supported source types."""
    TELEGRAM = "telegram"
    INSTAGRAM = "instagram"
    FACEBOOK = "facebook"
    WEBSITE = "website"


class RunStatus(str, Enum):
    """Scrape run status."""
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass
class ScrapedMessage:
    """Represents a single scraped message/post."""
    external_id: str  # Source-specific ID (e.g., Telegram message ID)
    text: str
    posted_at: datetime
    author: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ScrapeResult:
    """Result of a scrape operation."""
    fetched_count: int
    messages: List[ScrapedMessage]
    cursor: Dict[str, Any]  # Next position to resume from
    source_meta: Dict[str, Any]  # Metadata about the source (channel info, etc.)
    error: Optional[str] = None
    is_complete: bool = False  # True when date_range scraping is complete
