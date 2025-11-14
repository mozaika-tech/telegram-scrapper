# Monitoring Guide

## Check Recent Scrape Runs

```sql
SELECT source_identifier, started_at, status, fetched_count, error_message
FROM scrape_runs
ORDER BY started_at DESC LIMIT 10;
```

## Check Sent Messages

```sql
SELECT sm.external_id, sm.sent_at, s.source_identifier
FROM sent_messages sm
JOIN sources s ON sm.source_id = s.id
ORDER BY sm.sent_at DESC LIMIT 20;
```

## Check Message Delivery Stats

```sql
-- Count sent messages per source
SELECT s.source_identifier, COUNT(*) as sent_count
FROM sent_messages sm
JOIN sources s ON sm.source_id = s.id
GROUP BY s.source_identifier
ORDER BY sent_count DESC;

-- Recent message delivery activity
SELECT DATE_TRUNC('hour', sent_at) as hour, COUNT(*) as messages_sent
FROM sent_messages
WHERE sent_at > NOW() - INTERVAL '24 hours'
GROUP BY hour
ORDER BY hour DESC;
```

## Check Cursor Position

```sql
SELECT s.source_identifier, sc.cursor_data, sc.updated_at
FROM source_cursors sc
JOIN sources s ON sc.source_id = s.id;
```

## Managing Sources

**Pause a source:**

```sql
UPDATE sources SET status = 'paused' WHERE id = 1;
```

**Resume a source:**

```sql
UPDATE sources SET status = 'active' WHERE id = 1;
```

**Disable a schedule:**

```sql
UPDATE scrape_schedules SET enabled = false WHERE id = 1;
```

**Reset cursor (start from scratch):**

```sql
DELETE FROM source_cursors WHERE source_id = 1;
```
