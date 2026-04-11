package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"orderflow/internal/config"
	"orderflow/internal/events"
	"orderflow/internal/idempotency"
	"orderflow/internal/kafka"
	"orderflow/internal/lifecycle"
	"orderflow/internal/notify"
	"orderflow/internal/obs"

	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := config.Load()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	ctx, stop := lifecycle.SignalContext()
	defer stop()

	shutdownTracer, err := obs.InitTracer(context.Background(), "notification-worker", cfg.OTLPEndpoint)
	if err != nil {
		slog.Error("init tracer failed", "err", err)
		os.Exit(1)
	}
	defer shutdownTracer(context.Background())

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer rdb.Close()

	consumer := kafka.NewConsumer(cfg.KafkaBrokers, "notification-worker",
		events.TopicPaymentSucceeded, events.TopicPaymentFailed)
	defer consumer.Close()

	handler := notify.NewHandler(idempotency.NewStore(rdb, 24*time.Hour))

	shutdownOps := lifecycle.ServeOps(cfg.HTTPAddr)
	slog.Info("notification-worker started", "http", cfg.HTTPAddr)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := consumer.Run(ctx, handler.Handle); err != nil {
			slog.Error("consumer stopped", "err", err)
		}
	}()

	<-ctx.Done()
	slog.Info("notification-worker shutting down")
	<-done

	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownOps(sctx)
}
