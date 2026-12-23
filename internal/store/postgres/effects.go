package postgres

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/jackc/pgx/v5"
)

func (s *Store) IncrementCounterOnce(ctx context.Context, jobID string, epoch int64, counterName string) (bool, error) {
	if strings.TrimSpace(counterName) == "" {
		return false, errors.New("counter name is required")
	}

	txCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	tx, err := s.pool.BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, err
	}

	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cleanupCancel()
		_ = tx.Rollback(cleanupCtx)
	}()

	var lockedID string
	err = tx.QueryRow(txCtx, `SELECT id FROM jobs WHERE id = $1 AND lease_epoch=$2 AND status = 'running' AND leased_until > clock_timestamp() FOR UPDATE`,
		jobID, epoch).Scan(&lockedID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, job.ErrLostLease
	}
	if err != nil {
		return false, err
	}
	receipt, err := tx.Exec(txCtx, `
		INSERT INTO job_effects (job_id, effect_name)
		VALUES ($1, 'counter.increment')
		ON CONFLICT (job_id, effect_name) DO NOTHING
	`, jobID)
	if err != nil {
		return false, err
	}
	applied := receipt.RowsAffected() == 1
	if applied {
		_, err = tx.Exec(txCtx, `
			INSERT INTO counters (name, value)
			VALUES ($1, 1)
			ON CONFLICT (name) DO UPDATE
			SET value = counters.value + 1,
			    updated_at = clock_timestamp()
		`, counterName)
		if err != nil {
			return false, err
		}
	}

	var ownsLease bool
	err = tx.QueryRow(txCtx, `
		SELECT status = 'running'
		   AND lease_epoch = $2
		   AND COALESCE(leased_until > clock_timestamp(), false)
		FROM jobs
		WHERE id = $1
	`, jobID, epoch).Scan(&ownsLease)
	if err != nil {
		return false, err
	}
	if !ownsLease {
		return false, job.ErrLostLease
	}
	if err := tx.Commit(txCtx); err != nil {
		return false, err
	}
	return applied, nil
}
