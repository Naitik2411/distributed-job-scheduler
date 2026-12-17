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

type failingStore struct {
}

func (failingStore) Insert(ctx context.Context, j job.Job) error {
	return errors.New("database unavailable")
}

func TestCreateJob_InsertFails(t *testing.T) {
	queue := make(chan job.Job, 1)
	h := handler.NewHandler(failingStore{}, queue, slog.Default())
	body := strings.NewReader(`{"type":"echo"}`)
	req := httptest.NewRequest(http.MethodPost, "/jobs", body)
	res := httptest.NewRecorder()

	h.CreateJob(res, req)

	if res.Code != http.StatusInternalServerError {
		t.Fatalf("expected http 500, got %d", res.Code)
	}

	if len(queue) != 0 {
		t.Fatal("a job reached the queue even after its database insert failed")
	}
}
