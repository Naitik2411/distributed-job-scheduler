package handler_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Naitik2411/distributed-job-scheduler/internal/handler"
	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

type failingStore struct{}

func (failingStore) Insert(ctx context.Context, j job.Job) error {
	return errors.New("database unavailable")
}

func (failingStore) Requeue(ctx context.Context, id string) (job.Job, error) {
	return job.Job{}, errors.New("database unavailable")
}

func TestCreateJob_InsertFails(t *testing.T) {
	h := handler.NewHandler(failingStore{}, slog.New(slog.DiscardHandler))
	body := strings.NewReader(`{"type":"echo"}`)
	req := httptest.NewRequest(http.MethodPost, "/jobs", body)
	res := httptest.NewRecorder()

	h.CreateJob(res, req)

	if res.Code != http.StatusInternalServerError {
		t.Fatalf("expected http 500, got %d", res.Code)
	}
}
