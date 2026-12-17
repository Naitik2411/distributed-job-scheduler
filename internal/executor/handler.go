package executor

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"
)

func Echo(_ context.Context, payload json.RawMessage, logger *slog.Logger) error {
	logger.Info("echo", "payload", string(payload))
	return nil
}

func Sleep(ctx context.Context, payload json.RawMessage, logger *slog.Logger) error {
	var p struct {
		Seconds int `json:"seconds"`
	}

	err := json.Unmarshal(payload, &p)
	if err != nil {
		return err
	}

	if p.Seconds <= 0 {
		p.Seconds = 1
	}

	logger.Info("sleeping", "seconds", p.Seconds)

	timer := time.NewTimer(time.Duration(p.Seconds) * time.Second)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func Fail(_ context.Context, _ json.RawMessage, _ *slog.Logger) error {
	return errors.New("forced failure")
}
