package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"orderflow/internal/config"
	"orderflow/internal/lifecycle"
)

func main() {
	cfg := config.Load()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	ctx, stop := lifecycle.SignalContext()
	defer stop()

	shutdownOps := lifecycle.ServeOps(cfg.HTTPAddr)
	slog.Info("notification-worker started (skeleton)", "http", cfg.HTTPAddr)

	<-ctx.Done()
	slog.Info("notification-worker shutting down")

	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownOps(sctx)
}
