package config

import (
	"os"
	"strings"
)

type Config struct {
	GRPCAddr     string
	HTTPAddr     string
	DBURL        string
	KafkaBrokers []string
	RedisAddr    string
	GatewayURL   string
	OTLPEndpoint string
}

func Load() Config {
	return Config{
		GRPCAddr:     getenv("ORDERFLOW_GRPC_ADDR", ":50051"),
		HTTPAddr:     getenv("ORDERFLOW_HTTP_ADDR", ":8081"),
		DBURL:        getenv("ORDERFLOW_DB_URL", "postgres://orderflow:orderflow@localhost:5432/orderflow?sslmode=disable"),
		KafkaBrokers: strings.Split(getenv("ORDERFLOW_KAFKA_BROKERS", "localhost:9092"), ","),
		RedisAddr:    getenv("ORDERFLOW_REDIS_ADDR", "localhost:6379"),
		GatewayURL:   getenv("ORDERFLOW_GATEWAY_URL", "http://localhost:9100/charge"),
		OTLPEndpoint: getenv("ORDERFLOW_OTLP_ENDPOINT", "localhost:4317"),
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
