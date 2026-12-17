package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/executor"
	"github.com/Naitik2411/distributed-job-scheduler/internal/handler"
	"github.com/Naitik2411/distributed-job-scheduler/internal/job"
	"github.com/Naitik2411/distributed-job-scheduler/internal/store/postgres"
	"github.com/Naitik2411/distributed-job-scheduler/internal/worker"
)

func main() {

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	databaseURL := envOr(
		"DATABASE_URL",
		"postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable",
	)

	store, err := postgres.New(ctx, databaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	queue := make(chan job.Job, 64)
	logger := slog.Default()

	h := handler.NewHandler(store, queue, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", h.CreateJob)

	registry := executor.NewRegistry()
	registry.Register("echo", executor.Echo)
	registry.Register("sleep", executor.Sleep)
	registry.Register("fail", executor.Fail)

	go worker.Run(ctx, queue, registry.Execute)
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

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
