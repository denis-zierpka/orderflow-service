package payment

import (
	"context"
	"fmt"
	"net/http"

	"orderflow/internal/resilience"
)

type Gateway struct {
	url    string
	client *http.Client
}

func NewGateway(url string) *Gateway {
	return &Gateway{url: url, client: &http.Client{}}
}

func (g *Gateway) charge(ctx context.Context, orderID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Order-Id", orderID)

	resp, err := g.client.Do(req)
	if err != nil {
		return fmt.Errorf("gateway request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("gateway status %d", resp.StatusCode)
	}
	return nil
}

type resilientCharger struct {
	gw     *Gateway
	runner *resilience.Runner
}

// NewResilientCharger wraps the gateway call in timeout + retry + circuit breaker.
func NewResilientCharger(gw *Gateway, runner *resilience.Runner) Charger {
	return resilientCharger{gw: gw, runner: runner}
}

func (c resilientCharger) Charge(ctx context.Context, orderID string, amountCents int64) error {
	return c.runner.Call(ctx, func(ctx context.Context) error {
		return c.gw.charge(ctx, orderID)
	})
}
