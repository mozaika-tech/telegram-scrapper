-- Generic scraper framework database schema
-- Supports multiple source types (Telegram, Instagram, Facebook, etc.)

-- Enum types
CREATE TYPE source_type_enum AS ENUM ('telegram', 'instagram', 'facebook', 'website');
CREATE TYPE source_status_enum AS ENUM ('active', 'paused');
CREATE TYPE run_status_enum AS ENUM ('running', 'completed', 'failed');

-- What to scrape
CREATE TABLE sources (
    id BIGSERIAL PRIMARY KEY,
    source_type source_type_enum NOT NULL,
    source_identifier TEXT NOT NULL,  -- Generic identifier (e.g., "mozaika-main")
    display_name TEXT,
    status source_status_enum NOT NULL DEFAULT 'active',
    config JSONB NOT NULL DEFAULT '{}',  -- Source-type specific config
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_scraped_at TIMESTAMPTZ,
    UNIQUE(source_type, source_identifier)
);
CREATE INDEX idx_sources_type_status ON sources(source_type, status, last_scraped_at);

-- When to scrape
CREATE TABLE scrape_schedules (
    id BIGSERIAL PRIMARY KEY,
    source_id BIGINT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    interval_minutes INT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT true,
    next_run_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_schedules_next_run ON scrape_schedules(next_run_at) WHERE enabled = true;

-- Execution log
CREATE TABLE scrape_runs (
    id BIGSERIAL PRIMARY KEY,
    source_id BIGINT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    schedule_id BIGINT REFERENCES scrape_schedules(id) ON DELETE SET NULL,
    source_type source_type_enum NOT NULL,
    source_identifier TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status run_status_enum NOT NULL DEFAULT 'running',
    fetched_count INT DEFAULT 0,
    error_message TEXT,
    source_meta JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_scrape_runs_source ON scrape_runs(source_id, started_at DESC);

-- Resume position per source
CREATE TABLE source_cursors (
    source_id BIGINT PRIMARY KEY REFERENCES sources(id) ON DELETE CASCADE,
    cursor_data JSONB NOT NULL DEFAULT '{}',  -- Scraper-specific cursor
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Outbox: Single table for scraped messages and SQS delivery tracking
-- Combines message storage with delivery status for simplicity
CREATE TYPE outbox_status_enum AS ENUM ('pending', 'processing', 'sent', 'failed');

CREATE TABLE outbox (
    id BIGSERIAL PRIMARY KEY,
    source_id BIGINT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    run_id BIGINT NOT NULL REFERENCES scrape_runs(id) ON DELETE CASCADE,

    -- Message content
    external_id TEXT NOT NULL,  -- Source-specific message ID (e.g., Telegram message ID)
    text TEXT NOT NULL,
    posted_at TIMESTAMPTZ NOT NULL,
    author TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',  -- Source-specific metadata

    -- Delivery tracking
    status outbox_status_enum NOT NULL DEFAULT 'pending',
    retry_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    last_error TEXT,

    -- Timestamps
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ,
    sent_at TIMESTAMPTZ,

    -- Idempotency: ensure same message isn't scraped twice
    UNIQUE(source_id, external_id)
);

CREATE INDEX idx_outbox_status ON outbox(status, created_at) WHERE status IN ('pending', 'failed');
CREATE INDEX idx_outbox_source ON outbox(source_id, posted_at DESC);
CREATE INDEX idx_outbox_run ON outbox(run_id);
CREATE INDEX idx_outbox_posted_at ON outbox(posted_at);
