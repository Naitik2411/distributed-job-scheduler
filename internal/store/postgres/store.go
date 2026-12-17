package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, err
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Insert(ctx context.Context, j job.Job) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO jobs (
			id, type, payload, status, attempts, run_at, leased_until, lease_epoch, idempotency_key, last_error)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`, j.ID, j.Type, []byte(j.Payload), string(j.Status), j.Attempts,
		j.RunAt,
		j.LeasedUntil,
		j.LeaseEpoch,
		j.IdempotencyKey,
		j.LastError,
	)
	return err
}

func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration) (*job.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	row := tx.QueryRow(ctx, `
		SELECT id, type, payload, status, attempts, run_at,
		       leased_until, lease_epoch, idempotency_key, last_error
		FROM jobs
		WHERE status = 'pending'
		  AND run_at <= NOW()
		ORDER BY run_at
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`)

	var j job.Job
	var status string
	var payload []byte

	err = row.Scan(
		&j.ID, &j.Type, &payload, &status, &j.Attempts, &j.RunAt,
		&j.LeasedUntil, &j.LeaseEpoch, &j.IdempotencyKey, &j.LastError,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
		return nil, err
	}

	j.Payload = payload
	j.Status = job.Status(status)
	leaseUntil := time.Now().UTC().Add(lease)
	j.LeaseEpoch++
	j.Status = job.StatusRunning
	j.Attempts++
	j.LeasedUntil = &leaseUntil

	_, err = tx.Exec(ctx, `
		UPDATE jobs
		SET status = $2,
		    attempts = $3,
		    leased_until = $4,
		    lease_epoch = $5,
		    updated_at = NOW()
		WHERE id = $1
	`, j.ID, string(j.Status), j.Attempts, j.LeasedUntil, j.LeaseEpoch)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	_ = workerID // use later for ownership column if you add one
	return &j, nil
}

func (s *Store) MarkSucceeded(ctx context.Context, id string, epoch int64) error {
	cmd, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'succeeded',
		    leased_until = NULL,
		    last_error = '',
		    updated_at = NOW()
		WHERE id = $1 AND lease_epoch = $2 AND status = 'running' AND leased_until > clock_timestamp()
	`, id, epoch)
	if err != nil {
		return err
	}
	if cmd.RowsAffected() == 0 {
		return errors.New("lost lease or job not running")
	}
	return nil
}

func (s *Store) ReclaimExpired(ctx context.Context) (int64, error) {
	cmd, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    leased_until = NULL,
		    updated_at = NOW()
		WHERE status IN ('leased', 'running')
		  AND leased_until IS NOT NULL
		  AND leased_until < NOW()
	`)
	if err != nil {
		return 0, err
	}
	return cmd.RowsAffected(), nil
}

func (s *Store) MarkFailed(ctx context.Context, id string, epoch int64, lastErr string) error {
	cmd, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'failed',
		    leased_until = NULL,
		    last_error = $3,
		    updated_at = NOW()
		WHERE id = $1 AND lease_epoch = $2 AND status = 'running' AND leased_until > clock_timestamp()
	`, id, epoch, lastErr)
	if err != nil {
		return err
	}
	if cmd.RowsAffected() == 0 {
		return errors.New("lost lease or job not running")
	}
	return nil
}

func (s *Store) ScheduleRetry(ctx context.Context, id string, epoch int64, delay time.Duration, lastErr string) error {
	cmd, err := s.pool.Exec(ctx, `UPDATE jobs SET status = 'pending', 
	run_at = clock_timestamp()+make_interval(secs => $3::double precision), leased_until=NULL, last_error=$4
	,updated_at=clock_timestamp() WHERE id = $1 AND lease_epoch=$2 AND status='running' AND leased_until > clock_timestamp()`,
		id, epoch, delay.Seconds(), lastErr)

	if err != nil {
		return err
	}
	if cmd.RowsAffected() == 0 {
		return errors.New("last lease or job not running")
	}
	return nil
}
