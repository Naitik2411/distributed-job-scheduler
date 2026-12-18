package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Naitik2411/distributed-job-scheduler/internal/config"
	"github.com/Naitik2411/distributed-job-scheduler/internal/executor"
	"github.com/Naitik2411/distributed-job-scheduler/internal/handler"
	applog "github.com/Naitik2411/distributed-job-scheduler/internal/logger"
	"github.com/Naitik2411/distributed-job-scheduler/internal/store/postgres"
	"github.com/Naitik2411/distributed-job-scheduler/internal/worker"
)

func main() {
	logger := applog.New()
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := postgres.New(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	n, err := store.ReclaimExpired(ctx, cfg.MaxAttempts)
	if err != nil {
		logger.Error("reclaim expired leases failed", "error", err)
		os.Exit(1)
	}
	logger.Info("reclaimed expired leases", "count", n)

	h := handler.NewHandler(store, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", h.CreateJob)
	mux.HandleFunc("POST /jobs/{id}/requeue", h.RequeueJob)

	registry := executor.NewRegistry(logger)
	registry.Register("echo", executor.Echo)
	registry.Register("sleep", executor.Sleep)
	registry.Register("fail", executor.Fail)

	go worker.Run(ctx, store, registry.Execute, logger, cfg)
	go worker.RunLeaseRecovery(ctx, store, cfg.MaxAttempts, logger)

	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: mux}
	go func() {
		logger.Info("server listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown failed", "error", err)
	}
	logger.Info("shutdown complete")
}
