package handler

import (
	"context"
	"log/slog"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

type JobInserter interface {
	Insert(ctx context.Context, j job.Job) error
}

type Handler struct {
	store  JobInserter
	queue  chan<- job.Job
	logger *slog.Logger
}

func NewHandler(store JobInserter, queue chan<- job.Job, logger *slog.Logger) *Handler {
	return &Handler{
		store:  store,
		queue:  queue,
		logger: logger,
	}
}
