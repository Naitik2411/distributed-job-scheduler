-- +goose Up
CREATE UNIQUE INDEX jobs_idempotency_key_unique
    ON jobs (idempotency_key)
    WHERE idempotency_key <> '';

-- +goose Down
DROP INDEX jobs_idempotency_key_unique;