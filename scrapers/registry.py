"""Scraper registry for mapping source types to scraper implementations."""

from typing import Type, Dict

from framework.models import SourceType
from framework.base_scraper import BaseScraper


# Import scraper implementations
from .telegram_scraper import TelegramScraper


# Registry mapping source types to scraper classes
SCRAPER_REGISTRY: Dict[SourceType, Type[BaseScraper]] = {
    SourceType.TELEGRAM: TelegramScraper,
    # Future scrapers can be added here:
    # SourceType.INSTAGRAM: InstagramScraper,
    # SourceType.FACEBOOK: FacebookScraper,
}


def get_scraper(source_type: SourceType) -> Type[BaseScraper]:
    """
    Get the scraper class for a given source type.

    Args:
        source_type: The source type

    Returns:
        Scraper class

    Raises:
        ValueError: If no scraper is registered for the source type
    """
    if source_type not in SCRAPER_REGISTRY:
        raise ValueError(f"No scraper registered for source type: {source_type}")
    return SCRAPER_REGISTRY[source_type]
