# Telegram Scraper Setup Guide

This guide covers everything you need to configure and run the Telegram scraper.

## Required Credentials

To scrape Telegram channels, you need:

### 1. Telegram API Credentials (Required)

- **API ID** and **API Hash** from https://my.telegram.org/apps

**Steps to obtain:**
1. Log in with your Telegram phone number
2. Navigate to "API development tools"
3. Create a new application (any name/description works)
4. Copy the `api_id` and `api_hash` values
5. Add them to your `.env` file:
   ```bash
   TELEGRAM_API_ID=your_api_id
   TELEGRAM_API_HASH=your_api_hash
   TELEGRAM_SESSION_NAME=scraper_session
   ```

### 2. Phone Number Authentication (First run only)

On the first run, you'll be prompted to authenticate:
- Enter your Telegram phone number (with country code)
- Enter the verification code sent to your Telegram app
- A session file (e.g., `scraper_session.session`) will be created

**Important**:
- Keep the session file secure - it provides full access to your Telegram account
- Don't commit the session file to version control
- Add `*.session` to your `.gitignore`

### 3. Channel ID (Required per source)

Telegram channels are identified by numeric IDs (e.g., `-1001234567890`).

#### How to Find Channel ID

**Option A - Using Python Script:**

```python
from telethon.sync import TelegramClient

api_id = YOUR_API_ID
api_hash = "YOUR_API_HASH"

with TelegramClient('session', api_id, api_hash) as client:
    # For public channels: use @username or plain username
    channel = client.get_entity('channelname')
    print(f"Channel ID: {channel.id}")

    # For private channels: use invite link
    channel = client.get_entity('https://t.me/+InviteHash')
    print(f"Channel ID: {channel.id}")
```

**Option B - Using Web Telegram:**
1. Open the channel in https://web.telegram.org
2. The URL will contain the channel ID (e.g., `web.telegram.org/k/#-1001234567890`)

**Option C - Using Bot API:**
1. Forward a message from the channel to [@userinfobot](https://t.me/userinfobot)
2. The bot will reply with the channel ID

## Configuration Options

The scraper configuration is stored in the `sources.config` JSONB column in PostgreSQL.

### Full Configuration Schema

```json
{
  "telegram": {
    "channel_id": -1001234567890  // Required: Numeric channel ID
  },
  "scrape_range": {
    // Option A: Scrape last N messages
    "type": "last_n_messages",
    "count": 100

    // Option B: Scrape date range (specific period)
    "type": "date_range",
    "start_date": "2025-01-01T00:00:00Z",  // ISO 8601 format
    "end_date": "2025-01-31T23:59:59Z"     // Optional

    // Option C: Scrape from date onwards (open-ended)
    "type": "date_range",
    "start_date": "2025-01-01T00:00:00Z"
    // No end_date = scrape until latest message
  },
  "filters": {
    "skip_forwarded": false,      // Skip forwarded messages? (default: false)
    "min_text_length": 50,        // Minimum text length in characters
    "max_text_length": 10000      // Maximum text length in characters
  },
  "rate_limiting": {
    "batch_size": 100,            // Messages per batch (1-100, default: 100)
    "wait_time": 2                // Wait time between batches in seconds (>= 1, default: 2)
  }
}
```

### Configuration Examples

#### Example 1: Scrape last 100 messages

```json
{
  "telegram": {
    "channel_id": -1001234567890
  },
  "scrape_range": {
    "type": "last_n_messages",
    "count": 100
  }
}
```

#### Example 2: Historical data (specific date range)

```json
{
  "telegram": {
    "channel_id": -1001234567890
  },
  "scrape_range": {
    "type": "date_range",
    "start_date": "2024-01-01T00:00:00Z",
    "end_date": "2024-12-31T23:59:59Z"
  },
  "filters": {
    "skip_forwarded": true,
    "min_text_length": 100
  }
}
```

#### Example 3: Continuous scraping from a date

```json
{
  "telegram": {
    "channel_id": -1001234567890
  },
  "scrape_range": {
    "type": "date_range",
    "start_date": "2025-01-01T00:00:00Z"
  }
}
```

## Adding a Telegram Source

Once you have the channel ID and configuration, add a source to the database:

```sql
-- Insert source
INSERT INTO sources (source_type, source_identifier, display_name, config)
VALUES (
  'telegram',
  'my-channel',  -- Unique identifier for your records
  'My Telegram Channel',
  '{
    "telegram": {"channel_id": -1001234567890},
    "scrape_range": {"type": "last_n_messages", "count": 100}
  }'::jsonb
);

-- Create schedule (scrape every 6 hours)
INSERT INTO scrape_schedules (source_id, interval_minutes, next_run_at)
VALUES (
  (SELECT id FROM sources WHERE source_identifier = 'my-channel'),
  360,
  NOW()
);
```

## Troubleshooting

### "Phone number is invalid"
- Ensure you include the country code (e.g., `+1234567890`)
- Use the same phone number registered with your Telegram account

### "Channel not found" or "Access denied"
- For public channels: Verify you can access it in your Telegram app
- For private channels: Join the channel first, then get the ID
- Check that the channel ID is correct and negative (e.g., `-1001234567890`)

### "FloodWaitError"
- Telegram has rate limits; the scraper will automatically wait
- Reduce `batch_size` or increase `wait_time` in your config
- Don't run multiple scrapers with the same account simultaneously

### Session expires
- Delete the `.session` file and re-authenticate
- Ensure you're not using the same session in multiple places

## Rate Limits & Best Practices

1. **Respect Telegram's rate limits**: Default `wait_time: 2` seconds is safe
2. **Batch size**: 100 messages per batch is optimal for most channels
3. **Scheduling**: For active channels, scrape every 1-6 hours
4. **Session management**: Use one session per account, don't share sessions
5. **Error monitoring**: Check `scrape_runs` table for failed runs and error messages
