package config

import (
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
}

func Load() Config {
	return Config{
		HTTPAddr:      envOr("HTTP_ADDR", ":8080"),
		DatabaseURL:   envOr("DATABASE_URL", "postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable"),
		QueueCapacity: envInt("QUEUE_CAPACITY", 64),
		LeaseDuration: envDuration("LEASE_DURATION", 30*time.Second),
		PollInterval:  envDuration("POLL_INTERVAL", 500*time.Millisecond),
		WorkerID:      envOr("WORKER_ID", "worker-1"),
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
