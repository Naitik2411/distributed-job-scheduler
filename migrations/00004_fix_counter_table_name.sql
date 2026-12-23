-- Forward-only repair for databases that applied migration 3 with "counter".
-- Fresh databases already have "counters" and need no change.
-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF to_regclass('public.counter') IS NOT NULL THEN
        IF to_regclass('public.counters') IS NOT NULL THEN
            RAISE EXCEPTION 'Both counter and counters exist; reconcile them before migrating';
        END IF;
        ALTER TABLE public.counter RENAME TO counters;
    ELSIF to_regclass('public.counters') IS NULL THEN
        RAISE EXCEPTION 'Neither counter nor counters exists; check migration 3';
    END IF;
END;
$$;
-- +goose StatementEnd
