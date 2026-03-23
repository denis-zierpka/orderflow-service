package main

import (
	"log/slog"
	"net/http"
	"os"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	addr := getenv("GATEWAY_ADDR", ":9100")

	http.HandleFunc("/charge", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	slog.Info("payment-gateway-mock started (skeleton)", "addr", addr)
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
