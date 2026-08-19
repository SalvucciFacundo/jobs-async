-- jobs-async: PostgreSQL schema for the async job processor.
-- The jobs table is the source of truth for job state; Redis is transport.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    status            TEXT NOT NULL CHECK (status IN
                      ('pending','running','succeeded','failed','dlq')),
    attempts          INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_retries       INTEGER NOT NULL DEFAULT 5 CHECK (max_retries >= 0),
    next_run_at       TIMESTAMPTZ,
    idempotency_key   TEXT,
    force_fail        BOOLEAN NOT NULL DEFAULT FALSE,
    payload           JSONB NOT NULL,
    error             TEXT,
    worker_name       TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    last_heartbeat_at TIMESTAMPTZ,
    published_at      TIMESTAMPTZ
);

-- Idempotent creation: duplicate keys must resolve to the existing row.
CREATE UNIQUE INDEX jobs_idempotency_key_uidx
    ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Claim and reconciliation hot path: find pending/running jobs by run time.
CREATE INDEX jobs_status_next_run_idx ON jobs (status, next_run_at)
    WHERE status IN ('pending', 'running');

-- Dashboard "recent jobs" query (SSE replay) by most recent update.
CREATE INDEX jobs_status_updated_idx ON jobs (status, updated_at DESC);

-- Fallback ordering for newest-first listing.
CREATE INDEX jobs_created_at_idx ON jobs (created_at DESC);
