package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/config"
	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/Naitik2411/distributed-job-scheduler/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

func Run(
	ctx context.Context,
	store *postgres.Store,
	execute func(context.Context, job.Job) error,
	logger *slog.Logger,
	cfg config.Config,
) {
	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()

	logger.Info("worker started", "worker_id", cfg.WorkerID)

	for {
		select {
		case <-ctx.Done():
			logger.Info("worker stopping", "worker_id", cfg.WorkerID)
			return

		case <-ticker.C:
			j, err := store.Claim(ctx, cfg.WorkerID, cfg.LeaseDuration)
			if err != nil {
				if !errors.Is(err, pgx.ErrNoRows) {
					logger.Error("claim failed", "worker_id", cfg.WorkerID, "error", err)
				}
				continue
			}

			logger.Info("job started",
				"job_id", j.ID,
				"type", j.Type,
				"attempt", j.Attempts,
				"epoch", j.LeaseEpoch,
			)

			err = execute(ctx, *j)
			if err != nil {
				if markErr := store.MarkFailed(ctx, j.ID, j.LeaseEpoch, err.Error()); markErr != nil {
					logger.Error("mark failed", "job_id", j.ID, "error", markErr)
				}
				logger.Error("job failed", "job_id", j.ID, "error", err)
				continue
			}

			if markErr := store.MarkSucceeded(ctx, j.ID, j.LeaseEpoch); markErr != nil {
				logger.Error("mark succeeded", "job_id", j.ID, "error", markErr)
				continue
			}
			logger.Info("job succeeded", "job_id", j.ID)
		}
	}
}
