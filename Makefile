.PHONY: gen build test test-integration lint up down demo tidy

gen:
	buf generate
	sqlc generate

build:
	go build -o bin/order-api ./cmd/order-api
	go build -o bin/payment-worker ./cmd/payment-worker
	go build -o bin/notification-worker ./cmd/notification-worker
	go build -o bin/payment-gateway-mock ./cmd/payment-gateway-mock

test:
	go test -race ./...

test-integration:
	go test -race -tags integration ./...

lint:
	go vet ./...

tidy:
	go mod tidy

up:
	docker compose up -d

down:
	docker compose down

demo:
	go run ./cmd/demo
