package payment

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"orderflow/internal/events"
	"orderflow/internal/idempotency"
	"orderflow/internal/kafka"
	"orderflow/internal/order"

	"github.com/google/uuid"
)

type Publisher interface {
	Publish(ctx context.Context, topic, key string, headers map[string]string, value []byte) error
}

type Charger interface {
	Charge(ctx context.Context, orderID string, amountCents int64) error
}

type Handler struct {
	repo      *order.Repo
	idemp     *idempotency.Store
	publisher Publisher
	charger   Charger
}

func NewHandler(repo *order.Repo, idemp *idempotency.Store, publisher Publisher, charger Charger) *Handler {
	return &Handler{repo: repo, idemp: idemp, publisher: publisher, charger: charger}
}

func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	var ev events.OrderCreated
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		slog.Error("bad order.created payload, dropping", "err", err)
		return nil
	}

	claimed, err := h.idemp.TryClaim(ctx, ev.EventID)
	if err != nil {
		return err
	}
	if !claimed {
		slog.Info("duplicate event, skipping", "event_id", ev.EventID, "order_id", ev.OrderID)
		return nil
	}

	if err := h.process(ctx, ev); err != nil {
		h.idemp.Release(ctx, ev.EventID)
		return err
	}
	return nil
}

func (h *Handler) process(ctx context.Context, ev events.OrderCreated) error {
	id, err := uuid.Parse(ev.OrderID)
	if err != nil {
		slog.Error("bad order id, dropping", "order_id", ev.OrderID)
		return nil
	}

	if err := h.charger.Charge(ctx, ev.OrderID, ev.AmountCents); err != nil {
		slog.Warn("charge failed", "order_id", ev.OrderID, "err", err)
		return h.finish(ctx, id, ev.OrderID, order.StatusFailed, events.TopicPaymentFailed, events.TypePaymentFailed, false)
	}
	return h.finish(ctx, id, ev.OrderID, order.StatusPaid, events.TopicPaymentSucceeded, events.TypePaymentSucceeded, true)
}

func (h *Handler) finish(ctx context.Context, id uuid.UUID, orderID, status, topic, evType string, success bool) error {
	transitioned, err := h.repo.SetStatus(ctx, id, status)
	if err != nil {
		return err
	}
	if !transitioned {
		slog.Info("order already terminal, skipping publish", "order_id", orderID)
		return nil
	}

	res := events.PaymentResult{
		EventID:    uuid.NewString(),
		OrderID:    orderID,
		Success:    success,
		OccurredAt: time.Now().UTC(),
	}
	payload, err := json.Marshal(res)
	if err != nil {
		return err
	}
	headers := map[string]string{
		"event_id":   res.EventID,
		"event_type": evType,
	}
	return h.publisher.Publish(ctx, topic, orderID, headers, payload)
}
