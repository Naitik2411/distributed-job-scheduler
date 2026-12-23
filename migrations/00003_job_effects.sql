-- +goose Up
CREATE TABLE counters (
    name TEXT PRIMARY KEY,
    value BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE job_effects (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    effect_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_id, effect_name)
);

-- +goose Down
DROP TABLE job_effects;
DROP TABLE counters;