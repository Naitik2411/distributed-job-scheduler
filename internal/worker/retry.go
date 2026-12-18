package worker

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

func isRetryable(j job.Job, err error) bool {
	return j.Type == "sleep" && errors.Is(err, context.DeadlineExceeded)
}

func shouldRetry(j job.Job, err error, maxAttempts int) bool {
	return isRetryable(j, err) && j.Attempts < maxAttempts
}
func retryDelay(attempt int) time.Duration {
	const base = 2 * time.Second
	const capDelay = 30 * time.Second

	window := base
	for n := 1; n < attempt && window < capDelay; n++ {
		window = min(window*2, capDelay)
	}

	half := window / 2
	return half + rand.N(window-half)
}
