package postgres

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestIncrementCounterOnce_ReplayAfterCrash(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	jobID := uuid.NewString()
	counterName := "test-counter-" + uuid.NewString()

	// Delete receipts before their parent job because of the foreign key.
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cleanupCancel()

		queries := []struct {
			sql string
			arg string
		}{
			{"DELETE FROM job_effects WHERE job_id = $1", jobID},
			{"DELETE FROM jobs WHERE id = $1", jobID},
			{"DELETE FROM counters WHERE name = $1", counterName},
		}

		for _, q := range queries {
			if _, err := store.pool.Exec(cleanupCtx, q.sql, q.arg); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}()

	// Set up an already-claimed job with a valid lease.
	_, err = store.pool.Exec(ctx, `
		INSERT INTO jobs (
			id, type, status, attempts, run_at,
			leased_until, lease_epoch
		)
		VALUES (
			$1, 'counter.increment', 'running', 1,
			clock_timestamp(),
			clock_timestamp() + INTERVAL '5 minutes',
			1
		)
	`, jobID)
	if err != nil {
		t.Fatal(err)
	}

	// Attempt 1 commits its effect.
	applied, err := store.IncrementCounterOnce(ctx, jobID, 1, counterName)
	if err != nil {
		t.Fatal(err)
	}
	if !applied {
		t.Fatal("first execution must apply the increment")
	}

	// Do not call MarkSucceeded.
	// Simulate recovery followed by a new claim, with epoch 2.
	_, err = store.pool.Exec(ctx, `
		UPDATE jobs
		SET attempts = 2,
		    lease_epoch = 2,
		    leased_until = clock_timestamp() + INTERVAL '5 minutes'
		WHERE id = $1
	`, jobID)
	if err != nil {
		t.Fatal(err)
	}

	// The old worker must be rejected, even though a receipt exists.
	applied, err = store.IncrementCounterOnce(ctx, jobID, 1, counterName)
	if !errors.Is(err, job.ErrLostLease) {
		t.Fatalf("want lost lease for stale worker, got %v", err)
	}
	if applied {
		t.Fatal("stale worker must not apply an effect")
	}

	// The new worker owns the job, but the effect is already committed.
	applied, err = store.IncrementCounterOnce(ctx, jobID, 2, counterName)
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("replay must skip the existing effect")
	}

	var value int64
	err = store.pool.QueryRow(ctx,
		"SELECT value FROM counters WHERE name = $1",
		counterName,
	).Scan(&value)
	if err != nil {
		t.Fatal(err)
	}
	if value != 1 {
		t.Fatalf("want counter value 1, got %d", value)
	}

	var receipts int
	err = store.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM job_effects
		WHERE job_id = $1 AND effect_name = 'counter.increment'
	`, jobID).Scan(&receipts)
	if err != nil {
		t.Fatal(err)
	}
	if receipts != 1 {
		t.Fatalf("want exactly 1 receipt, got %d", receipts)
	}
}

func TestIncrementCounterOnce_RollsBackReceipt(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	jobID := uuid.NewString()
	counterName := "rollback-test-" + uuid.NewString()

	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cleanupCancel()

		queries := []struct {
			sql string
			arg string
		}{
			{"DELETE FROM job_effects WHERE job_id = $1", jobID},
			{"DELETE FROM jobs WHERE id = $1", jobID},
			{"DELETE FROM counters WHERE name = $1", counterName},
		}

		for _, q := range queries {
			if _, err := store.pool.Exec(cleanupCtx, q.sql, q.arg); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}()

	_, err = store.pool.Exec(ctx, `
		INSERT INTO jobs (
			id, type, status, attempts, run_at,
			leased_until, lease_epoch
		)
		VALUES (
			$1, 'counter.increment', 'running', 1,
			clock_timestamp(),
			clock_timestamp() + INTERVAL '5 minutes',
			1
		)
	`, jobID)
	if err != nil {
		t.Fatal(err)
	}

	const maxInt64 int64 = 9223372036854775807

	_, err = store.pool.Exec(ctx,
		"INSERT INTO counters (name, value) VALUES ($1, $2)",
		counterName, maxInt64,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Receipt insertion succeeds, but incrementing the counter overflows.
	applied, err := store.IncrementCounterOnce(ctx, jobID, 1, counterName)

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "22003" {
		t.Fatalf("want numeric overflow SQLSTATE 22003, got %v", err)
	}
	if applied {
		t.Fatal("failed transaction must not report an applied effect")
	}

	var receipts int
	err = store.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM job_effects
		WHERE job_id = $1
	`, jobID).Scan(&receipts)
	if err != nil {
		t.Fatal(err)
	}
	if receipts != 0 {
		t.Fatalf("receipt must roll back, got %d receipts", receipts)
	}

	var value int64
	err = store.pool.QueryRow(ctx,
		"SELECT value FROM counters WHERE name = $1",
		counterName,
	).Scan(&value)
	if err != nil {
		t.Fatal(err)
	}
	if value != maxInt64 {
		t.Fatalf("counter changed after rollback: %d", value)
	}

	// Repair only this test counter, then retry under the same valid lease.
	_, err = store.pool.Exec(ctx,
		"UPDATE counters SET value = 0 WHERE name = $1",
		counterName,
	)
	if err != nil {
		t.Fatal(err)
	}

	applied, err = store.IncrementCounterOnce(ctx, jobID, 1, counterName)
	if err != nil {
		t.Fatal(err)
	}
	if !applied {
		t.Fatal("retry must apply: the failed transaction left no receipt")
	}

	err = store.pool.QueryRow(ctx,
		"SELECT value FROM counters WHERE name = $1",
		counterName,
	).Scan(&value)
	if err != nil {
		t.Fatal(err)
	}
	if value != 1 {
		t.Fatalf("want counter value 1 after retry, got %d", value)
	}

	err = store.pool.QueryRow(ctx,
		"SELECT COUNT(*) FROM job_effects WHERE job_id = $1",
		jobID,
	).Scan(&receipts)
	if err != nil {
		t.Fatal(err)
	}
	if receipts != 1 {
		t.Fatalf("want one receipt after successful retry, got %d", receipts)
	}
}
