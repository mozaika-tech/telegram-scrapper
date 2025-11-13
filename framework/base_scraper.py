"""Base scraper abstract class."""

from abc import ABC, abstractmethod
from typing import Optional, Dict, Any

from .models import SourceType, ScrapeResult


class BaseScraper(ABC):
    """Abstract base class for all scrapers."""

    def __init__(self, source_id: int, config: Dict[str, Any]):
        """
        Initialize the scraper.

        Args:
            source_id: Database ID of the source
            config: Source-specific configuration from sources.config
        """
        self.source_id = source_id
        self.config = config

    @property
    @abstractmethod
    def source_type(self) -> SourceType:
        """Return the source type this scraper handles."""
        pass

    @abstractmethod
    def validate_config(self) -> bool:
        """
        Validate the configuration.

        Returns:
            True if config is valid, False otherwise

        Raises:
            ValueError: If config is invalid with explanation
        """
        pass

    @abstractmethod
    async def initialize(self) -> None:
        """
        Initialize the scraper (create clients, authenticate, etc.).

        This is called once before scraping starts.
        """
        pass

    @abstractmethod
    async def scrape(self, cursor: Optional[Dict[str, Any]] = None) -> ScrapeResult:
        """
        Perform the scraping operation.

        Args:
            cursor: Resume position from previous scrape (if any)

        Returns:
            ScrapeResult with messages, new cursor, and metadata
        """
        pass

    @abstractmethod
    async def cleanup(self) -> None:
        """
        Cleanup resources (disconnect clients, close connections, etc.).

        This is called after scraping completes or on error.
        """
        pass
