package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

func TestExecuteAttemptRejectsLateSuccess(t *testing.T) {
	err := executeAttempt(context.Background(), job.Job{}, 20*time.Millisecond, func(ctx context.Context, _ job.Job) error {
		<-ctx.Done()
		return nil
	})

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
}

func TestExecuteAttemptDoesNotStartWithExpiredLease(t *testing.T) {
	expired := time.Now().Add(-time.Second)
	err := executeAttempt(context.Background(), job.Job{LeasedUntil: &expired}, time.Minute,
		func(context.Context, job.Job) error {
			t.Fatal("executor called after lease expired")
			return nil
		})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
}

func TestShouldRetry(t *testing.T) {
	j := job.Job{Type: "sleep", Attempts: 1}
	if !shouldRetry(j, context.DeadlineExceeded, 3) {
		t.Fatal("expected a timed out sleep to retry")
	}
	if shouldRetry(j, errors.New("invalid payload"), 3) {
		t.Fatal("invalid payload must not retry")
	}
	j.Attempts = 3
	if shouldRetry(j, context.DeadlineExceeded, 3) {
		t.Fatal("exhausted job must not retry")
	}
	j.Type, j.Attempts = "fail", 1
	if shouldRetry(j, context.DeadlineExceeded, 3) {
		t.Fatal("job type not opted into retries must not retry")
	}
}
