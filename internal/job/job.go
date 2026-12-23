package job

import (
	"encoding/json"
	"errors"
	"time"
)

type Status string

const (
	StatusPending   Status = "pending"
	StatusLeased    Status = "leased"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	StatusDead      Status = "dead"
)

type Job struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	Attempts       int             `json:"attempts"`
	RunAt          time.Time       `json:"run_at"`
	LeasedUntil    *time.Time      `json:"leased_until"`
	LeaseEpoch     int64           `json:"lease_epoch"`
	IdempotencyKey string          `json:"idempotency_key"`
	LastError      string          `json:"last_error"`
}

var ErrJobNotRequeueable = errors.New("job not found or not in a requeueable state")
var ErrIdempotencyConflict = errors.New("idempotency key already used with a different request")
var ErrLostLease = errors.New("job lease lost or expired")
