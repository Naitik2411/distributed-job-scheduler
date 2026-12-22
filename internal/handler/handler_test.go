package handler_test

import (
	"context"
	"encoding/json"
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

func (failingStore) InsertOrGet(ctx context.Context, j job.Job) (job.Job, bool, error) {
	return job.Job{}, false, errors.New("database unavailable")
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

type submissionStore struct {
	failingStore // Provides Requeue for this submission-only fake.

	got     job.Job
	result  job.Job
	created bool
	err     error
}

func (s *submissionStore) InsertOrGet(
	_ context.Context,
	j job.Job,
) (job.Job, bool, error) {
	s.got = j
	return s.result, s.created, s.err
}

func TestCreateJob_Idempotency(t *testing.T) {
	tests := []struct {
		name       string
		key        string
		created    bool
		storeErr   error
		wantStatus int
	}{
		{
			name:       "new keyed submission",
			key:        "request-123",
			created:    true,
			wantStatus: http.StatusAccepted,
		},
		{
			name:       "replay",
			key:        "request-123",
			wantStatus: http.StatusOK,
		},
		{
			name:       "conflict",
			key:        "request-123",
			storeErr:   job.ErrIdempotencyConflict,
			wantStatus: http.StatusConflict,
		},
		{
			name:       "no key remains supported",
			created:    true,
			wantStatus: http.StatusAccepted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &submissionStore{
				result: job.Job{
					ID:     "persisted-job-id",
					Type:   "echo",
					Status: job.StatusPending,
				},
				created: tt.created,
				err:     tt.storeErr,
			}
			h := handler.NewHandler(store, slog.New(slog.DiscardHandler))

			req := httptest.NewRequest(http.MethodPost, "/jobs",
				strings.NewReader(`{"type":"echo","payload":{"msg":"hi"}}`))
			if tt.key != "" {
				req.Header.Set("Idempotency-Key", tt.key)
			}
			res := httptest.NewRecorder()

			h.CreateJob(res, req)

			if res.Code != tt.wantStatus {
				t.Fatalf("want status %d, got %d: %s",
					tt.wantStatus, res.Code, res.Body.String())
			}
			if store.got.IdempotencyKey != tt.key {
				t.Fatalf("key not passed to store: %q", store.got.IdempotencyKey)
			}
			if store.got.Type != "echo" {
				t.Fatalf("unexpected type: %s", store.got.Type)
			}
			if tt.storeErr == nil {
				var got job.Job
				if err := json.Unmarshal(res.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				if got.ID != store.result.ID {
					t.Fatalf("response must contain stored ID, got %s", got.ID)
				}
			}
		})
	}
}
