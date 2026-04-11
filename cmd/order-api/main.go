package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net"
	"os"
	"time"

	orderv1 "orderflow/gen/order/v1"
	"orderflow/internal/cache"
	"orderflow/internal/config"
	"orderflow/internal/events"
	"orderflow/internal/interceptor"
	"orderflow/internal/kafka"
	"orderflow/internal/lifecycle"
	"orderflow/internal/obs"
	"orderflow/internal/order"
	"orderflow/migrations"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	cfg := config.Load()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	ctx, stop := lifecycle.SignalContext()
	defer stop()

	shutdownTracer, err := obs.InitTracer(context.Background(), "order-api", cfg.OTLPEndpoint)
	if err != nil {
		slog.Error("init tracer failed", "err", err)
		os.Exit(1)
	}
	defer shutdownTracer(context.Background())

	if err := migrate(cfg.DBURL); err != nil {
		slog.Error("migrate failed", "err", err)
		os.Exit(1)
	}

	pool, err := pgxpool.New(context.Background(), cfg.DBURL)
	if err != nil {
		slog.Error("db connect failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := kafka.EnsureTopics(context.Background(), cfg.KafkaBrokers,
		events.TopicOrderCreated, events.TopicPaymentSucceeded,
		events.TopicPaymentFailed, events.TopicPaymentDLQ); err != nil {
		slog.Error("ensure topics failed", "err", err)
		os.Exit(1)
	}

	producer := kafka.NewProducer(cfg.KafkaBrokers)
	defer producer.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer rdb.Close()

	svc := order.NewService(order.NewRepo(pool), producer, cache.New(rdb, 5*time.Minute))

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			interceptor.RecoveryInterceptor,
			interceptor.LoggingInterceptor,
		),
	)
	orderv1.RegisterOrderServiceServer(grpcServer, svc)
	reflection.Register(grpcServer)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		slog.Error("listen failed", "err", err)
		os.Exit(1)
	}

	shutdownOps := lifecycle.ServeOps(cfg.HTTPAddr)

	go func() {
		slog.Info("order-api listening", "grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr)
		if err := grpcServer.Serve(lis); err != nil {
			slog.Error("serve failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("order-api shutting down")

	grpcServer.GracefulStop()
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownOps(sctx)
}

func migrate(dbURL string) error {
	sqlDB, err := sql.Open("pgx", dbURL)
	if err != nil {
		return err
	}
	defer sqlDB.Close()

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.Up(sqlDB, ".")
}
