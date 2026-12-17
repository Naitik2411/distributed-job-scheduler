package executor

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"
)

func Echo(_ context.Context, payload json.RawMessage) error {
	log.Printf("echo payload=%s", payload)
	return nil
}

func Sleep(ctx context.Context, payload json.RawMessage) error {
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

	timer := time.NewTimer(time.Duration(p.Seconds) * time.Second)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func Fail(_ context.Context, _ json.RawMessage) error {
	return errors.New("forced failure")
}
