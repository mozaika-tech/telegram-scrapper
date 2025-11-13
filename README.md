# Generic Scraper Framework
*here is only telegram specific stuff, idk wether make sence to keep separate project

A production-ready scraping framework that collects messages from various sources (Telegram, Instagram, etc.) and reliably delivers them to SQS using the transactional outbox pattern.

## Architecture

```
  [External Sources - Multiple platforms supported]

    ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
    │  Telegram   │  │  Instagram  │  │  Facebook   │  ...
    │  Channels   │  │   Accounts  │  │    Pages    │
    └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
           │                │                │
           └────────────────┴────────────────┘
                           │
                           v
┌─────────────────────────────────────────────────────────────────┐
│                         Scraper Framework                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────────┐          ┌──────────────────────┐            │
│  │  Scheduler   │─────────>│  Scraper Registry    │            │
│  │  (30s loop)  │          │  - TelegramScraper   │            │
│  └──────────────┘          │  - InstagramScraper  │            │
│                            │  - (extensible...)   │            │
│                            └──────────┬───────────┘            │
│                                       │                         │
│                                       v                         │
│                            ┌──────────────────────┐            │
│                            │   BaseScraper API    │            │
│                            │  - scrape()          │            │
│                            │  - validate_config() │            │
│                            └──────────┬───────────┘            │
│                                       │                         │
│                                       v                         │
│  ┌────────────────────────────────────────────────────────┐   │
│  │              PostgreSQL Database                        │   │
│  ├────────────────────────────────────────────────────────┤   │
│  │ sources            scrape_schedules    scrape_runs     │   │
│  │ source_cursors                                          │   │
│  │ ┌──────────────────────────────────────────────────┐   │   │
│  │ │          outbox (Messages + Delivery Status)     │   │   │
│  │ │  - stores message content (text, metadata, etc.) │   │   │
│  │ │  - tracks delivery status (pending/sent/failed)  │   │   │
│  │ │  - guarantees at-least-once delivery to SQS      │   │   │
│  │ └──────────────────────────────────────────────────┘   │   │
│  └───────────────────────┬────────────────────────────────┘   │
│                          │                                     │
│                          v                                     │
│  ┌──────────────────────────────────┐                         │
│  │    Outbox Processor (10s loop)   │                         │
│  │  - reads pending outbox entries  │                         │
│  │  - sends to SQS                  │                         │
│  │  - marks as sent/failed          │                         │
│  │  - retries on failure            │                         │
│  └────────────────┬─────────────────┘                         │
│                   │                                            │
└───────────────────┼────────────────────────────────────────────┘
                    │
                    v
              ┌──────────┐
              │   SQS    │
              └──────────┘
```

## How It Works

### 1. Generic Framework Design
The framework separates scraping logic into:
- **Framework layer** (`framework/`): Source-agnostic database operations, models, and base classes
- **Scraper implementations** (`scrapers/`): Source-specific logic (Telegram, Instagram, etc.)

This allows adding new sources without modifying the core framework.

### 2. Scraping Process
- **Scheduler** monitors `scrape_schedules` table and triggers scrapers at configured intervals
- **Scrapers** fetch messages from sources (e.g., Telegram channels) using source-specific APIs
- **Cursor management** tracks the last processed message, allowing resumption from where it left off
- **Deduplication** ensures the same message isn't stored twice (by `source_id` + `external_id`)

### 3. Transactional Outbox Pattern
Why we use it: Direct SQS delivery during scraping can fail due to network issues. The outbox pattern ensures reliable delivery:

**Single Table for Messages + Delivery:**
```python
# Scraper writes message directly to outbox table with status='pending'
INSERT INTO outbox (source_id, external_id, text, ..., status)
VALUES (..., 'pending')
ON CONFLICT (source_id, external_id) DO NOTHING;  # Idempotency
```

**Separate Processor:**
- Runs independently from scrapers
- Reads `outbox` entries with `status = 'pending'`
- Sends to SQS and marks as `sent`
- On failure: retries with exponential backoff
- Guarantees: at-least-once delivery (messages never lost)

### 4. Date Range Scraping
Supports two modes:
- **last_n_messages**: Scrape the most recent N messages (then resume from cursor)
- **date_range**: Scrape all messages between specific dates (useful for historical data)

## Project Structure

```
telegram-scraper/
├── main.py                      # Entry point (scheduler + outbox processor)
├── scheduler.py                 # Scheduler implementation
├── outbox_processor.py          # SQS delivery processor
├── schema.sql                   # Database schema
├── framework/                   # Generic framework
│   ├── models.py                # Data models
│   ├── base_scraper.py          # Abstract scraper interface
│   └── database.py              # Database operations
├── scrapers/                    # Scraper implementations
│   ├── registry.py              # Scraper registry
│   └── telegram_scraper.py      # Telegram implementation
├── tests/                       # Comprehensive test suite
└── docs/                        # Additional documentation
    ├── TESTING.md               # Testing guide
    └── ADDING_SCRAPER.md        # How to add new scrapers
```

## Setup

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Setup Database

```bash
createdb scraper_db
psql scraper_db < schema.sql
```

### 3. Configure Environment

```bash
cp .env.example .env
```

Edit `.env`:

```bash
DATABASE_URL=postgresql://user:password@localhost:5432/scraper_db

# Telegram API (get from https://my.telegram.org/apps)
TELEGRAM_API_ID=your_api_id
TELEGRAM_API_HASH=your_api_hash
TELEGRAM_SESSION_NAME=scraper_session

# AWS SQS (optional, for message delivery)
SQS_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/123456789012/scraper-messages
AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
```

### 4. Configure Scrapers

For Telegram scraper setup (API credentials, channel IDs, configuration options), see:
- **[Telegram Setup Guide](docs/TELEGRAM_SETUP.md)** - Complete guide for configuring Telegram scraper

### 5. Add a Source

**Scrape last 100 messages:**

```sql
INSERT INTO sources (source_type, source_identifier, display_name, config)
VALUES (
  'telegram',
  'my-channel',
  'My Telegram Channel',
  '{
    "telegram": {"channel_id": -1001234567890},
    "scrape_range": {"type": "last_n_messages", "count": 100},
    "filters": {"skip_forwarded": false, "min_text_length": 50}
  }'::jsonb
);

INSERT INTO scrape_schedules (source_id, interval_minutes, next_run_at)
VALUES (1, 360, NOW());
```

**Scrape by date range:**

```sql
INSERT INTO sources (source_type, source_identifier, display_name, config)
VALUES (
  'telegram',
  'historical-channel',
  'Historical Channel',
  '{
    "telegram": {"channel_id": -1001234567890},
    "scrape_range": {
      "type": "date_range",
      "start_date": "2025-01-01T00:00:00Z",
      "end_date": "2025-01-31T23:59:59Z"
    }
  }'::jsonb
);

INSERT INTO scrape_schedules (source_id, interval_minutes, next_run_at)
VALUES (2, 60, NOW());
```

**Finding Telegram channel ID:**

```python
from telethon.sync import TelegramClient
client = TelegramClient('session', api_id, api_hash)
client.start()
channel = client.get_entity('channel_username')
print(channel.id)  # Use this as channel_id
```

### 5. Run the Scraper

```bash
python main.py
```

First run will prompt for Telegram authentication (phone number + verification code). After that, a session file is created for subsequent runs.

The application runs two concurrent processes:
- **Scheduler**: Checks schedules every 30s and triggers scrapers
- **Outbox Processor**: Processes outbox entries every 10s and sends to SQS

## Further Documentation

- **[Telegram Setup Guide](docs/TELEGRAM_SETUP.md)** - Complete Telegram scraper configuration guide
- **[Testing Guide](docs/TESTING.md)** - Unit and integration testing with examples
- **[Monitoring Guide](docs/MONITORING.md)** - Query scraped data, manage sources, and troubleshoot issues
- **[Adding New Scrapers](docs/ADDING_SCRAPER.md)** - How to implement scrapers for new sources
