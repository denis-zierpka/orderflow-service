package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	orderv1 "orderflow/gen/order/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	grpcAddr := getenv("DEMO_GRPC_ADDR", "localhost:50051")
	gatewayURL := getenv("DEMO_GATEWAY_URL", "http://localhost:9100")

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close()
	client := orderv1.NewOrderServiceClient(conn)

	fmt.Println("== OrderFlow demo ==")

	setFailRate(gatewayURL, 0)
	fmt.Println("\n[1] Healthy gateway: 5 orders, expecting all PAID")
	report(client, createOrders(client, 5))

	setFailRate(gatewayURL, 1.0)
	fmt.Println("\n[2] Gateway failing 100%: 5 orders, expecting PAYMENT_FAILED + DLQ, breaker opens")
	report(client, createOrders(client, 5))

	setFailRate(gatewayURL, 0)
	fmt.Println("\n[3] Gateway healthy again: waiting for breaker to half-open, then 1 order, expecting PAID")
	time.Sleep(7 * time.Second)
	report(client, createOrders(client, 1))

	fmt.Println("\nDone. Take a look at:")
	fmt.Println("  Jaeger:     http://localhost:16686  (one trace spans order-api -> payment-worker -> notification-worker)")
	fmt.Println("  Prometheus: http://localhost:9090   (orderflow_breaker_state, orderflow_messages_processed_total)")
	fmt.Println("  DLQ:        docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic order.payment.DLQ --from-beginning --timeout-ms 3000")
}

func createOrders(client orderv1.OrderServiceClient, n int) []string {
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.CreateOrder(ctx, &orderv1.CreateOrderRequest{AmountCents: int64(1000 + i), Currency: "USD"})
		cancel()
		if err != nil {
			log.Printf("create order: %v", err)
			continue
		}
		ids = append(ids, resp.Order.Id)
	}
	return ids
}

func report(client orderv1.OrderServiceClient, ids []string) {
	deadline := time.Now().Add(25 * time.Second)
	counts := map[string]int{}
	for _, id := range ids {
		counts[waitTerminal(client, id, deadline)]++
	}
	for status, n := range counts {
		fmt.Printf("    %d x %s\n", n, status)
	}
}

func waitTerminal(client orderv1.OrderServiceClient, id string, deadline time.Time) string {
	last := "UNKNOWN"
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.GetOrder(ctx, &orderv1.GetOrderRequest{Id: id})
		cancel()
		if err == nil {
			last = resp.Order.Status
			if last != "PENDING" {
				return last
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return last
}

func setFailRate(gatewayURL string, rate float64) {
	resp, err := http.Post(fmt.Sprintf("%s/config?fail_rate=%.2f", gatewayURL, rate), "", nil)
	if err != nil {
		log.Printf("set fail rate: %v", err)
		return
	}
	resp.Body.Close()
	time.Sleep(500 * time.Millisecond)
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
