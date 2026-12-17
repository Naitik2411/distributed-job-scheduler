package executor

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

type JobHandler func(context.Context, json.RawMessage) error

type Registry struct {
	handlers map[string]JobHandler
}

func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]JobHandler),
	}
}

func (r *Registry) Register(jobType string, handler JobHandler) {
	r.handlers[jobType] = handler
}

func (r *Registry) Execute(ctx context.Context, j job.Job) error {
	handler, exists := r.handlers[j.Type]
	if !exists {
		return fmt.Errorf("unknown job type: %s", j.Type)
	}

	return handler(ctx, j.Payload)
}
