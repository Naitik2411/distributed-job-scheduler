package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

type JobHandler func(context.Context, json.RawMessage, *slog.Logger) error

type Registry struct {
	handlers map[string]JobHandler
	logger   *slog.Logger
}

func NewRegistry(logger *slog.Logger) *Registry {
	return &Registry{
		handlers: make(map[string]JobHandler),
		logger:   logger,
	}
}

func (r *Registry) Register(jobType string, handler JobHandler) {
	r.handlers[jobType] = handler
}

func (r *Registry) Execute(ctx context.Context, j job.Job) error {
	handler, exists := r.handlers[j.Type]
	if !exists {
		err := fmt.Errorf("unknown job type: %s", j.Type)
		r.logger.Error("unknown job type", "job_id", j.ID, "type", j.Type, "error", err)
		return err
	}

	return handler(ctx, j.Payload, r.logger)
}
