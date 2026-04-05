package main

import (
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"time"
)

// Flaky payment gateway for the demo: fails or hangs with configurable rates so
// the circuit breaker in payment-worker actually trips.
func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	addr := getenv("GATEWAY_ADDR", ":9100")
	failRate := getfloat("GATEWAY_FAIL_RATE", 0)
	hangRate := getfloat("GATEWAY_HANG_RATE", 0)
	hangFor := getduration("GATEWAY_HANG_FOR", 5*time.Second)

	http.HandleFunc("/charge", func(w http.ResponseWriter, r *http.Request) {
		x := rand.Float64()
		switch {
		case x < hangRate:
			time.Sleep(hangFor)
			w.WriteHeader(http.StatusOK)
		case x < hangRate+failRate:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})

	slog.Info("payment-gateway-mock started", "addr", addr, "fail_rate", failRate, "hang_rate", hangRate)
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
