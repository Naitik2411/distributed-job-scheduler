package handler

import (
	"context"
	"log/slog"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

type JobInserter interface {
	InsertOrGet(ctx context.Context, j job.Job) (job.Job, bool, error)
	Requeue(ctx context.Context, id string) (job.Job, error)
}

type Handler struct {
	store  JobInserter
	logger *slog.Logger
}

func NewHandler(store JobInserter, logger *slog.Logger) *Handler {
	return &Handler{
		store:  store,
		logger: logger,
	}
}
