package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr      string
	DatabaseURL   string
	QueueCapacity int
	LeaseDuration time.Duration
	PollInterval  time.Duration
	WorkerID      string
	JobTimeout    time.Duration
	MaxAttempts   int
}

func Load() Config {
	return Config{
		HTTPAddr:      envOr("HTTP_ADDR", ":8080"),
		DatabaseURL:   envOr("DATABASE_URL", "postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable"),
		QueueCapacity: envInt("QUEUE_CAPACITY", 64),
		LeaseDuration: envDuration("LEASE_DURATION", 30*time.Second),
		PollInterval:  envDuration("POLL_INTERVAL", 500*time.Millisecond),
		WorkerID:      envOr("WORKER_ID", "worker-1"),
		JobTimeout:    envDuration("JOB_TIMEOUT", 10*time.Second),
		MaxAttempts:   envInt("MAX_ATTEMPTS", 3),
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(k string, fallback int) int {
	v := os.Getenv(k)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
func envDuration(k string, fallback time.Duration) time.Duration {
	v := os.Getenv(k)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func (c Config) Validate() error {
	switch {
	case c.MaxAttempts < 1:
		return fmt.Errorf("MAX_ATTEMPTS must be at least 1")
	case c.PollInterval <= 0:
		return fmt.Errorf("POLL_INTERVAL must be positive")
	case c.LeaseDuration <= 0:
		return fmt.Errorf("LEASE_DURATION must be positive")
	case c.JobTimeout <= 0 || c.JobTimeout >= c.LeaseDuration:
		return fmt.Errorf("JOB_TIMEOUT must be positive and shorter than LEASE_DURATION")
	default:
		return nil
	}
}
