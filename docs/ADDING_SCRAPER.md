# Adding New Scrapers

## Overview

The framework is designed for extensibility. To add a new scraper (Instagram, Facebook, Twitter, etc.):

1. Implement the `BaseScraper` interface
2. Register the scraper in the registry
3. Add sources to the database

## Implementation Steps

### 1. Create Scraper Class

Create `scrapers/your_scraper.py` and implement `BaseScraper`:

**Required Methods:**

- `source_type` - Return the source type enum (e.g., `SourceType.INSTAGRAM`)
- `validate_config()` - Validate source configuration
- `initialize()` - Set up clients, authenticate
- `scrape(cursor)` - Fetch messages (resumable)
- `cleanup()` - Release resources

**Reference:** See `scrapers/telegram_scraper.py` for a complete example.

### 2. Register Scraper

Update `scrapers/registry.py`:

```python
from .your_scraper import YourScraper

SCRAPER_REGISTRY = {
    SourceType.TELEGRAM: TelegramScraper,
    SourceType.YOUR_SOURCE: YourScraper,  # Add this
}
```

### 3. Update Models

Add source type to `framework/models.py`:

```python
class SourceType(str, Enum):
    TELEGRAM = "telegram"
    YOUR_SOURCE = "your_source"  # Add this
```

### 4. Add Environment Variables

Update `.env.example` with any required credentials:

```bash
YOUR_SOURCE_API_KEY=...
YOUR_SOURCE_SECRET=...
```

### 5. Create Source in Database

```sql
INSERT INTO sources (source_type, source_identifier, display_name, config)
VALUES (
  'your_source',
  'source_identifier',
  'Display Name',
  '{
    "your_source": {
      "required_field": "value"
    },
    "scrape_range": {
      "type": "last_n_messages",
      "count": 50
    }
  }'::jsonb
);

INSERT INTO scrape_schedules (source_id, interval_minutes, next_run_at)
VALUES (1, 120, NOW());
```

## Key Concepts

### Cursor Format

Cursors enable resumable scraping. Return a JSON object that identifies the last processed item:

```python
return ScrapeResult(
    messages=[...],
    cursor={"last_id": "123", "last_timestamp": "2025-01-01T00:00:00Z"},
    ...
)
```

### Message Format

All scrapers return `ScrapedMessage` objects:

```python
ScrapedMessage(
    external_id="unique_id",     # Unique per source
    text="content",               # Main content
    posted_at=datetime(...),      # When posted
    metadata={...}                # Optional source-specific data
)
```

### Configuration Schema

Define your config schema in JSONB. Example:

```json
{
  "your_source": {
    "account_id": "123",
    "other_setting": "value"
  },
  "scrape_range": {
    "type": "last_n_messages",
    "count": 100
  },
  "filters": {
    "custom_filter": "value"
  }
}
```

## Testing

Create `tests/test_your_scraper.py`:

- Mock the external API client
- Test basic scraping
- Test cursor management
- Test filters and edge cases

See `tests/test_telegram_scraper.py` for reference.

## Best Practices

1. **Validate early** - Catch config errors in `validate_config()`
2. **Handle errors** - Wrap API calls in try/catch
3. **Respect rate limits** - Add delays if needed
4. **Use metadata** - Store source-specific data in the `metadata` field
5. **Clean up** - Release resources in `cleanup()`
6. **Test thoroughly** - Mock API responses and test edge cases
