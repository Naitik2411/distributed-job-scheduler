package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
)

func TestInsertOrGet(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	key := "test-" + uuid.NewString()
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := store.pool.Exec(cleanupCtx,
			"DELETE FROM jobs WHERE idempotency_key = $1", key); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()

	input := job.Job{
		ID:             uuid.NewString(),
		Type:           "echo",
		Payload:        json.RawMessage(`{"a":1,"b":2}`),
		Status:         job.StatusPending,
		RunAt:          time.Now().UTC().Add(time.Hour),
		IdempotencyKey: key,
	}

	first, created, err := store.InsertOrGet(ctx, input)
	if err != nil || !created {
		t.Fatalf("first insert: created=%v err=%v", created, err)
	}

	input.ID = uuid.NewString()
	input.Payload = json.RawMessage(`{"b":2,"a":1}`)

	second, created, err := store.InsertOrGet(ctx, input)
	if err != nil || created {
		t.Fatalf("duplicate: created=%v err=%v", created, err)
	}
	if second.ID != first.ID {
		t.Fatalf("duplicate returned another job: %s", second.ID)
	}

	input.Payload = json.RawMessage(`{"a":99}`)
	_, _, err = store.InsertOrGet(ctx, input)
	if !errors.Is(err, job.ErrIdempotencyConflict) {
		t.Fatalf("want idempotency conflict, got %v", err)
	}
}

func TestInsertOrGetConcurrent(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	key := "concurrent-test-" + uuid.NewString()
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cleanupCancel()

		if _, err := store.pool.Exec(cleanupCtx,
			"DELETE FROM jobs WHERE idempotency_key = $1", key); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()

	const submissions = 10

	type result struct {
		job     job.Job
		created bool
		err     error
	}

	start := make(chan struct{})
	results := make(chan result, submissions)
	runAt := time.Now().UTC().Add(time.Hour)

	for i := 0; i < submissions; i++ {
		input := job.Job{
			ID:             uuid.NewString(),
			Type:           "echo",
			Payload:        json.RawMessage(`{"msg":"same request"}`),
			Status:         job.StatusPending,
			RunAt:          runAt,
			IdempotencyKey: key,
		}

		go func(j job.Job) {
			<-start

			saved, created, err := store.InsertOrGet(ctx, j)
			results <- result{
				job:     saved,
				created: created,
				err:     err,
			}
		}(input)
	}

	// Release all submissions together.
	close(start)

	var expectedID string
	createdCount := 0

	for i := 0; i < submissions; i++ {
		r := <-results
		if r.err != nil {
			t.Errorf("submission failed: %v", r.err)
			continue
		}

		if expectedID == "" {
			expectedID = r.job.ID
		}
		if r.job.ID != expectedID {
			t.Errorf("want job ID %s, got %s", expectedID, r.job.ID)
		}
		if r.created {
			createdCount++
		}
	}

	if createdCount != 1 {
		t.Errorf("want exactly 1 creation, got %d", createdCount)
	}

	var count int
	err = store.pool.QueryRow(ctx,
		"SELECT COUNT(*) FROM jobs WHERE idempotency_key = $1",
		key,
	).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Errorf("want exactly 1 stored row, got %d", count)
	}
}
