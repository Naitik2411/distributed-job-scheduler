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

			err = executeAttempt(ctx, *j, cfg.JobTimeout, execute)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				if shouldRetry(*j, err, cfg.MaxAttempts) {
					delay := retryDelay(j.Attempts)
					if retryErr := store.ScheduleRetry(ctx, j.ID, j.LeaseEpoch, delay, err.Error()); retryErr != nil {
						logger.ErrorContext(ctx, "could not schedule job retry", "job_id", j.ID, "epoch", j.LeaseEpoch, "error", retryErr)
					} else {
						logger.WarnContext(ctx, "job retry scheduled", "job_id", j.ID, "attempt", j.Attempts, "delay", delay, "error", err)
					}
					continue
				}
				if markErr := store.MarkFailed(ctx, j.ID, j.LeaseEpoch, err.Error()); markErr != nil {
					logger.ErrorContext(ctx, "could not record job failure", "job_id", j.ID, "epoch", j.LeaseEpoch, "error", markErr)
				}
				logger.WarnContext(ctx, "job failed",
					"job_id", j.ID, "attempt", j.Attempts,
					"timed_out", errors.Is(err, context.DeadlineExceeded), "error", err)
				continue
			}

			if markErr := store.MarkSucceeded(ctx, j.ID, j.LeaseEpoch); markErr != nil {
				logger.Error("mark succeeded", "job_id", j.ID, "error", markErr)
				continue
			}
			logger.InfoContext(ctx, "job succeeded", "job_id", j.ID)
		}
	}
}

func executeAttempt(ctx context.Context, j job.Job, timeout time.Duration, execute func(context.Context, job.Job) error) error {
	deadline := time.Now().Add(timeout)
	if j.LeasedUntil != nil && j.LeasedUntil.Before(deadline) {
		deadline = *j.LeasedUntil
	}

	attemptCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	if err := attemptCtx.Err(); err != nil {
		return err
	}

	err := execute(attemptCtx, j)
	if ctxErr := attemptCtx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}
