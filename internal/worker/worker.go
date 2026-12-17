package worker

import (
	"context"
	"log"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
)

func Run(
	ctx context.Context,
	queue <-chan job.Job,
	execute func(context.Context, job.Job) error,
) {
	for {
		select {
		case <-ctx.Done():
			return

		case j, ok := <-queue:
			if !ok {
				return
			}

			j.Status = job.StatusRunning
			j.Attempts++
			log.Printf("running job id=%s type=%s attempt=%d",
				j.ID, j.Type, j.Attempts)

			err := execute(ctx, j)
			if err != nil {
				j.Status = job.StatusFailed
				j.LastError = err.Error()
				log.Printf("job failed id=%s err=%v", j.ID, err)
				continue
			}

			j.Status = job.StatusSucceeded
			log.Printf("job succeeded id=%s", j.ID)
		}
	}
}
