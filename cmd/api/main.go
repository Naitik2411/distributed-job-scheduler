package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
)

type enqueueRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func main() {

	queue := make(chan job.Job, 64)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go worker(ctx, queue)
	mux := http.NewServeMux()

	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var req enqueueRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}

		if req.Type == "" {
			http.Error(w, "invalid or empty type", http.StatusBadRequest)
			return
		}
		if len(req.Payload) == 0 {
			req.Payload = json.RawMessage(`{}`)
		}

		j := job.Job{
			ID:       uuid.NewString(),
			Type:     req.Type,
			Payload:  req.Payload,
			Status:   job.StatusPending,
			Attempts: 0,
			RunAt:    time.Now().UTC(),
		}

		select {
		case queue <- j:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(j)
		default:
			http.Error(w, "queue full", http.StatusServiceUnavailable)
		}
	})

	srv := &http.Server{Addr: ":8080", Handler: mux}
	go func() {
		log.Println("server listening on :8080")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Println("shutdown complete (in-memory jobs are gone)")
}

func execute(ctx context.Context, j job.Job) error {
	switch j.Type {
	case "echo":
		log.Printf("echo payload=%s", string(j.Payload))
		return nil
	case "sleep":
		var p struct {
			Seconds int `json:"seconds"`
		}
		if err := json.Unmarshal(j.Payload, &p); err != nil {
			return err
		}
		if p.Seconds <= 0 {
			p.Seconds = 1
		}
		t := time.NewTimer(time.Duration(p.Seconds) * time.Second)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
	case "fail":
		return errors.New("forced failure")
	default:
		return errors.New("unknown job type: " + j.Type)
	}
}

func worker(ctx context.Context, queue <-chan job.Job) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-queue:
			j.Status = job.StatusRunning
			j.Attempts++
			log.Printf("running job id = %s type = %s attempt = %s", j.ID, j.Type, j.Attempts)

			err := execute(ctx, j)
			if err != nil {
				j.Status = job.StatusFailed
				j.LastError = err.Error()
				log.Printf("job failed id=%s err=%s", j.ID, err)
				continue
			}
			j.Status = job.StatusSucceeded
			log.Printf("job succeeded id=%s", j.ID)
		}
	}

}
