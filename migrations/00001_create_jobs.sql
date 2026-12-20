-- +goose Up
CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    type            TEXT NOT NULL,
    payload         JSONB NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL,
    attempts        INT NOT NULL DEFAULT 0,
    run_at          TIMESTAMPTZ NOT NULL,
    leased_until    TIMESTAMPTZ,
    lease_epoch     BIGINT NOT NULL DEFAULT 0,
    idempotency_key  TEXT NOT NULL DEFAULT '',
    last_error      TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS jobs_pending_run_at_idx
    ON jobs (run_at)
    WHERE status = 'pending';

DROP INDEX IF EXISTS jobs_lease_expiry_idx;

CREATE INDEX jobs_lease_expiry_idx
    ON jobs (leased_until)
    WHERE status IN ('leased', 'running');