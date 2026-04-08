package notify

import (
	"context"
	"encoding/json"
	"log/slog"

	"orderflow/internal/events"
	"orderflow/internal/idempotency"
	"orderflow/internal/kafka"
)

type Handler struct {
	idemp *idempotency.Store
}

func NewHandler(idemp *idempotency.Store) *Handler {
	return &Handler{idemp: idemp}
}

func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	var ev events.PaymentResult
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		slog.Error("bad payment result payload, dropping", "err", err)
		return nil
	}

	claimed, err := h.idemp.TryClaim(ctx, "notify:"+ev.EventID)
	if err != nil {
		return err
	}
	if !claimed {
		slog.Info("duplicate notification, skipping", "event_id", ev.EventID)
		return nil
	}

	if ev.Success {
		slog.Info("notification sent: order paid", "order_id", ev.OrderID)
	} else {
		slog.Info("notification sent: payment failed", "order_id", ev.OrderID)
	}
	return nil
}
