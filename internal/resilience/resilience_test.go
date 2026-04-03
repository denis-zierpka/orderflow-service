package resilience

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sony/gobreaker/v2"
)

func TestCallRetriesThenSucceeds(t *testing.T) {
	r := New(Config{AttemptTimeout: time.Second, MaxRetries: 3, BreakerName: "t1", FailThreshold: 100, OpenTimeout: time.Second})

	calls := 0
	err := r.Call(context.Background(), func(ctx context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("boom")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("want success, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("want 3 attempts, got %d", calls)
	}
}

func TestBreakerOpensAfterThreshold(t *testing.T) {
	r := New(Config{AttemptTimeout: time.Second, MaxRetries: 0, BreakerName: "t2", FailThreshold: 3, OpenTimeout: time.Minute})

	fail := func(ctx context.Context) error { return errors.New("boom") }
	for i := 0; i < 3; i++ {
		_ = r.Call(context.Background(), fail)
	}

	called := false
	err := r.Call(context.Background(), func(ctx context.Context) error {
		called = true
		return nil
	})
	if !errors.Is(err, gobreaker.ErrOpenState) {
		t.Fatalf("want ErrOpenState, got %v", err)
	}
	if called {
		t.Fatal("fn must not run while breaker is open")
	}
}
