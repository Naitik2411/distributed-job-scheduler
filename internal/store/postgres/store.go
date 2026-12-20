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

func (s *Store) ReclaimExpired(ctx context.Context, maxAttempts int) (int64, error) {
	cmd, err := s.pool.Exec(ctx, `
		WITH EXPIRED AS (
			SELECT id FROM jobs WHERE status IN ('leased', 'running')
			AND leased_until <= statement_timestamp()
			ORDER BY leased_until, id	
			LIMIT 100
			FOR UPDATE SKIP LOCKED
		)
			UPDATE jobs as j
			SET status = CASE 
				WHEN j.type = 'sleep' and j.attempts < $1 THEN 'pending'
				ELSE 'dead'
			END,
			run_at =CASE
				WHEN j.type = 'sleep' and j.attempts < $1 THEN statement_timestamp()
				ELSE j.run_at
			END,
			leased_until = NULL,
			last_error = CASE
				WHEN j.type <> 'sleep' THEN 'lease_expired; outcome unknown, automatic replay disabled'
		        WHEN j.attempts >= $1 THEN 'lease expired; attempt limit reached'
		        ELSE 'lease expired before completion'
		    END,
		    updated_at = statement_timestamp()
		FROM expired
		WHERE j.id = expired.id
	`, int64(maxAttempts))
	if err != nil {
		return 0, err
	}
	return cmd.RowsAffected(), nil
}

func (s *Store) MarkDead(ctx context.Context, id string, epoch int64, lastErr string) error {
	return s.markTerminalFailure(ctx, id, epoch, job.StatusDead, lastErr)
}
func (s *Store) MarkFailed(ctx context.Context, id string, epoch int64, lastErr string) error {
	return s.markTerminalFailure(ctx, id, epoch, job.StatusFailed, lastErr)
}

func (s *Store) markTerminalFailure(ctx context.Context, id string, epoch int64, status job.Status, lastErr string) error {
	cmd, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = $3,
		    leased_until = NULL,
		    last_error = $4,
		    updated_at = clock_timestamp()
		WHERE id = $1 AND lease_epoch = $2 AND status = 'running' AND leased_until > clock_timestamp()
	`, id, epoch, string(status), lastErr)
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

func (s *Store) Requeue(ctx context.Context, id string) (job.Job, error) {
	var j job.Job
	var status string
	var payload []byte

	err := s.pool.QueryRow(ctx,
		` UPDATE jobs SET status = 'pending', 
	attempts = -, run_at = statement_timestamp(), leased_until = NULL, lease_epoch = lease_epoch+1,
	last_error = '', updated_at= statement_timestamp()	
	WHERE id = $1 AND status IN ('failed', 'dead')
	RETURNING id, type, payload, status, attempts, run_at, leaseed_until, lease_epoch,
	idempotency_key, last_error
	`, id).Scan(
		&j.ID, &j.Type, &payload, &status, &j.Attempts, &j.RunAt,
		&j.LeasedUntil, &j.LeaseEpoch, &j.IdempotencyKey, &j.LastError,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return job.Job{}, job.ErrJobNotRequeueable
	}
	if err != nil {
		return job.Job{}, err
	}

	j.Payload = payload
	j.Status = job.Status(status)
	return j, nil
}

func (s *Store) InsertOrGet(ctx context.Context, j job.Job) (job.Job, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return job.Job{}, false, err
	}
	defer tx.Rollback(ctx)

	cmd, err := tx.Exec(ctx, `
		INSERT INTO jobs (id, type, payload, status, attempts, run_at, leased_until, lease_epoch, idempotency_key, last_error)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT (idempotency_key) WHERE idempotency_key <> '' DO NOTHING
	`, j.ID, j.Type, []byte(j.Payload), string(j.Status),
		j.Attempts, j.RunAt, j.LeasedUntil, j.LeaseEpoch,
		j.IdempotencyKey, j.LastError)
	if err != nil {
		return job.Job{}, false, err
	}

	if cmd.RowsAffected() == 1 {
		if err := tx.Commit(ctx); err != nil {
			return job.Job{}, false, err
		}
		return j, true, nil
	}
	var existing job.Job
	var status string
	var payload []byte
	var matches bool
	err = tx.QueryRow(ctx, `
		SELECT id, type, payload, status, attempts, run_at,
		       leased_until, lease_epoch, idempotency_key, last_error,
		       (type = $2 AND payload = $3::jsonb)
		FROM jobs
		WHERE idempotency_key = $1
	`, j.IdempotencyKey, j.Type, []byte(j.Payload)).Scan(
		&existing.ID,
		&existing.Type,
		&payload,
		&status,
		&existing.Attempts,
		&existing.RunAt,
		&existing.LeasedUntil,
		&existing.LeaseEpoch,
		&existing.IdempotencyKey,
		&existing.LastError,
		&matches,
	)
	if err != nil {
		return job.Job{}, false, err
	}
	if !matches {
		return job.Job{}, false, job.ErrIdempotencyConflict
	}
	existing.Payload = payload
	existing.Status = job.Status(status)
	if err := tx.Commit(ctx); err != nil {
		return job.Job{}, false, err
	}
	return existing, false, nil
}
