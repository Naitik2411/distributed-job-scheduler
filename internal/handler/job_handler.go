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

	j := job.Job{
		ID:       uuid.NewString(),
		Type:     req.Type,
		Payload:  req.Payload,
		Status:   job.StatusPending,
		Attempts: 0,
		RunAt:    time.Now().UTC(),
	}

	err := h.store.Insert(r.Context(), j)
	if err != nil {
		h.logger.Error("failed to persist job", "job_id", j.ID, "error", err)
		http.Error(w, "failed to persist job", http.StatusInternalServerError)
		return
	}

	h.logger.Info("job accepted", "job_id", j.ID, "type", j.Type)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(j)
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
