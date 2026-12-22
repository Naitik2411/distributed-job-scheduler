package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
)

type enqueueRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func (h *Handler) CreateJob(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.logger.Error("invalid json", "error", err)
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	if req.Type == "" {
		http.Error(w, "invalid or empty type", http.StatusBadRequest)
		return
	}
	if len(req.Payload) == 0 {
		req.Payload = json.RawMessage(`{}`)
	}

	key := r.Header.Get("Idempotency-Key")
	if len(key) > 255 {
		http.Error(w, "idempotency key must be at most 255 bytes", http.StatusBadRequest)
		return
	}

	j := job.Job{
		ID:             uuid.NewString(),
		Type:           req.Type,
		Payload:        req.Payload,
		Status:         job.StatusPending,
		RunAt:          time.Now().UTC(),
		IdempotencyKey: key,
	}

	saved, created, err := h.store.InsertOrGet(r.Context(), j)
	if errors.Is(err, job.ErrIdempotencyConflict) {
		http.Error(w, "idempotency key already used with a different request",
			http.StatusConflict)
		return
	}
	if err != nil {
		h.logger.ErrorContext(r.Context(), "failed to submit job", "error", err)
		http.Error(w, "failed to persist job", http.StatusInternalServerError)
		return
	}

	status := http.StatusOK
	if created {
		status = http.StatusAccepted
	}

	h.logger.InfoContext(r.Context(), "job submission resolved",
		"job_id", saved.ID, "created", created)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(saved); err != nil {
		h.logger.ErrorContext(r.Context(), "failed to write job response",
			"job_id", saved.ID, "error", err)
	}
}

func (h *Handler) RequeueJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	j, err := h.store.Requeue(r.Context(), id)
	if errors.Is(err, job.ErrJobNotRequeueable) {
		h.logger.Warn("job requeue rejected", "job_id", id, "error", err)
		http.Error(w, "job not fond or not requeueable", http.StatusConflict)
		return
	}
	if err != nil {
		h.logger.Error("failed to requeue job", "job_id", id, "error", err)
		http.Error(w, "failed to requeue job", http.StatusInternalServerError)
		return
	}

	h.logger.Info("job requeued", "job_id", j.ID, "type", j.Type)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(j)
}
