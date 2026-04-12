package resilience

import (
	"context"
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sony/gobreaker/v2"
)

// breakerState: 0 closed, 1 half-open, 2 open (matches gobreaker's State values).
var breakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "orderflow_breaker_state",
	Help: "Circuit breaker state: 0 closed, 1 half-open, 2 open.",
}, []string{"name"})

type Config struct {
	AttemptTimeout time.Duration
	MaxRetries     uint64
	BreakerName    string
	FailThreshold  uint32
	OpenTimeout    time.Duration
}

type Runner struct {
	cfg Config
	cb  *gobreaker.CircuitBreaker[any]
}

func New(cfg Config) *Runner {
	cb := gobreaker.NewCircuitBreaker[any](gobreaker.Settings{
		Name:    cfg.BreakerName,
		Timeout: cfg.OpenTimeout,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			return c.ConsecutiveFailures >= cfg.FailThreshold
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			slog.Info("circuit breaker state change", "name", name, "from", from.String(), "to", to.String())
			breakerState.WithLabelValues(name).Set(float64(to))
		},
	})
	return &Runner{cfg: cfg, cb: cb}
}

// Call runs fn guarded by the circuit breaker; inside the breaker it retries with
// exponential backoff, and each attempt gets its own timeout. When the breaker is
// open Call fails fast without touching fn.
func (r *Runner) Call(ctx context.Context, fn func(context.Context) error) error {
	_, err := r.cb.Execute(func() (any, error) {
		eb := backoff.NewExponentialBackOff()
		eb.InitialInterval = 100 * time.Millisecond
		eb.MaxInterval = time.Second

		bo := backoff.WithContext(backoff.WithMaxRetries(eb, r.cfg.MaxRetries), ctx)

		return nil, backoff.Retry(func() error {
			actx, cancel := context.WithTimeout(ctx, r.cfg.AttemptTimeout)
			defer cancel()
			return fn(actx)
		}, bo)
	})
	return err
}
