# OrderFlow

Event-driven order pipeline on Go

### What's inside

- gRPC, protobuf
- Kafka: producer, consumer groups, manual offset commit
- idempotent consumers (Redis SETNX)
- timeout + retry + circuit breaker on the payment gateway
- DLQ for failed payments
- cache-aside with singleflight
- end-to-end tracing through Kafka headers (OTel, Jaeger)
- Prometheus metrics
- Postgres + sqlc, migrations (goose, embedded in the binary)
- graceful shutdown, config
- unit and integration tests
- docker and docker-compose

### Run

```
docker compose up -d --build
make demo
```

The demo runs three rounds: gateway healthy, gateway failing 100% (breaker opens,
orders go to the DLQ), gateway healthy again.

Jaeger on `:16686`, Prometheus on `:9090`, gRPC on `:50051`.

### Tests

```
make test              # unit
make test-integration  # needs docker
```

### Known gaps

- `order.created` is published after the DB commit, so a broker outage there loses
  the event and the order stays PENDING. Wants an outbox.
- singleflight is per-process, several order-api replicas would still need a Redis lock.

Services: order-api, payment-worker, notification-worker, payment-gateway-mock, see `cmd/`.
