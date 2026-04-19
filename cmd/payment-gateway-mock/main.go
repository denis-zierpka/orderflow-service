package main

import (
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// Flaky payment gateway for the demo. Fail/hang rates are configurable at start
// and at runtime via POST /config?fail_rate=..&hang_rate=.. so the demo can trip
// and recover the circuit breaker without restarts.
type gateway struct {
	mu       sync.Mutex
	failRate float64
	hangRate float64
	hangFor  time.Duration
}

func (g *gateway) charge(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	fr, hr, hf := g.failRate, g.hangRate, g.hangFor
	g.mu.Unlock()

	x := rand.Float64()
	switch {
	case x < hr:
		time.Sleep(hf)
		w.WriteHeader(http.StatusOK)
	case x < hr+fr:
		w.WriteHeader(http.StatusInternalServerError)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func (g *gateway) config(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if v := r.URL.Query().Get("fail_rate"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			g.failRate = f
		}
	}
	if v := r.URL.Query().Get("hang_rate"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			g.hangRate = f
		}
	}
	slog.Info("gateway reconfigured", "fail_rate", g.failRate, "hang_rate", g.hangRate)
	w.WriteHeader(http.StatusOK)
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	addr := getenv("GATEWAY_ADDR", ":9100")
	g := &gateway{
		failRate: getfloat("GATEWAY_FAIL_RATE", 0),
		hangRate: getfloat("GATEWAY_HANG_RATE", 0),
		hangFor:  getduration("GATEWAY_HANG_FOR", 5*time.Second),
	}

	http.HandleFunc("/charge", g.charge)
	http.HandleFunc("/config", g.config)
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })

	slog.Info("payment-gateway-mock started", "addr", addr, "fail_rate", g.failRate, "hang_rate", g.hangRate)
	if err := http.ListenAndServe(addr, nil); err != nil {
		slog.Error("gateway failed", "err", err)
		os.Exit(1)
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getfloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func getduration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
