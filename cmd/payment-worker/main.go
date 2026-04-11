package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"orderflow/internal/cache"
	"orderflow/internal/config"
	"orderflow/internal/events"
	"orderflow/internal/idempotency"
	"orderflow/internal/kafka"
	"orderflow/internal/lifecycle"
	"orderflow/internal/obs"
	"orderflow/internal/order"
	"orderflow/internal/payment"
	"orderflow/internal/resilience"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := config.Load()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	ctx, stop := lifecycle.SignalContext()
	defer stop()

	shutdownTracer, err := obs.InitTracer(context.Background(), "payment-worker", cfg.OTLPEndpoint)
	if err != nil {
		slog.Error("init tracer failed", "err", err)
		os.Exit(1)
	}
	defer shutdownTracer(context.Background())

	pool, err := pgxpool.New(context.Background(), cfg.DBURL)
	if err != nil {
		slog.Error("db connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer rdb.Close()

	if err := kafka.EnsureTopics(context.Background(), cfg.KafkaBrokers,
		events.TopicPaymentSucceeded, events.TopicPaymentFailed, events.TopicPaymentDLQ); err != nil {
		slog.Error("ensure topics failed", "err", err)
		os.Exit(1)
	}

	producer := kafka.NewProducer(cfg.KafkaBrokers)
	defer producer.Close()

	consumer := kafka.NewConsumer(cfg.KafkaBrokers, "payment-worker", events.TopicOrderCreated)
	defer consumer.Close()

	gateway := payment.NewGateway(cfg.GatewayURL)
	runner := resilience.New(resilience.Config{
		AttemptTimeout: 2 * time.Second,
		MaxRetries:     2,
		BreakerName:    "payment-gateway",
		FailThreshold:  3,
		OpenTimeout:    5 * time.Second,
	})

	handler := payment.NewHandler(
		order.NewRepo(pool),
		idempotency.NewStore(rdb, 24*time.Hour),
		producer,
		payment.NewResilientCharger(gateway, runner),
		cache.New(rdb, 5*time.Minute),
	)

	shutdownOps := lifecycle.ServeOps(cfg.HTTPAddr)
	slog.Info("payment-worker started", "http", cfg.HTTPAddr)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := consumer.Run(ctx, handler.Handle); err != nil {
			slog.Error("consumer stopped", "err", err)
		}
	}()

	<-ctx.Done()
	slog.Info("payment-worker shutting down")
	<-done

	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownOps(sctx)
}
