package worker

import (
	"context"
	"log/slog"
	"time"
)

type LeaseReclaimer interface {
	ReclaimExpired(ctx context.Context, maxAttempts int) (int64, error)
}

func RunLeaseRecovery(ctx context.Context, store LeaseReclaimer, maxAttempts int, logger *slog.Logger) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			n, err := store.ReclaimExpired(sweepCtx, maxAttempts)
			cancel()

			if ctx.Err() != nil {
				return
			}

			if err != nil {
				logger.ErrorContext(ctx, "lease recovery failed", "error", err)
			}

			if n > 0 {
				logger.InfoContext(ctx, "expired leases processed", "count", n)
			}
		}
	}
}
