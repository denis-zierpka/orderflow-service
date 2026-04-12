package interceptor

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var grpcRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "orderflow_grpc_requests_total",
	Help: "gRPC requests by method and status code.",
}, []string{"method", "code"})

func LoggingInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)

	code := status.Code(err).String()
	grpcRequests.WithLabelValues(info.FullMethod, code).Inc()

	attrs := []any{
		"method", info.FullMethod,
		"code", code,
		"duration", time.Since(start).String(),
	}
	if err != nil {
		slog.Error("grpc request failed", append(attrs, "err", err)...)
	} else {
		slog.Info("grpc request", attrs...)
	}
	return resp, err
}

func RecoveryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("panic recovered", "method", info.FullMethod, "panic", r)
			err = status.Errorf(codes.Internal, "internal error")
		}
	}()
	return handler(ctx, req)
}
