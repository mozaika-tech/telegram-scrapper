# Monitoring Guide

## Check Recent Scrape Runs

```sql
SELECT source_identifier, started_at, status, fetched_count, error_message
FROM scrape_runs
ORDER BY started_at DESC LIMIT 10;
```

## Check Messages

```sql
SELECT o.external_id, o.posted_at, o.text, o.status, s.source_identifier
FROM outbox o
JOIN sources s ON o.source_id = s.id
ORDER BY o.posted_at DESC LIMIT 20;
```

## Check Outbox Status

```sql
SELECT status, COUNT(*) FROM outbox GROUP BY status;

-- View failed deliveries
SELECT external_id, text, retry_count, last_error, posted_at
FROM outbox
WHERE status = 'failed'
ORDER BY created_at DESC;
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
