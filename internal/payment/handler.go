package payment

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"orderflow/internal/cache"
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
	cache     *cache.Cache
}

func NewHandler(repo *order.Repo, idemp *idempotency.Store, publisher Publisher, charger Charger, c *cache.Cache) *Handler {
	return &Handler{repo: repo, idemp: idemp, publisher: publisher, charger: charger, cache: c}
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
		slog.Warn("charge failed, routing to DLQ", "order_id", ev.OrderID, "err", err)
		return h.fail(ctx, id, ev, err)
	}
	return h.succeed(ctx, id, ev)
}

func (h *Handler) succeed(ctx context.Context, id uuid.UUID, ev events.OrderCreated) error {
	ok, err := h.repo.SetStatus(ctx, id, order.StatusPaid)
	if err != nil {
		return err
	}
	if !ok {
		slog.Info("order already terminal, skipping", "order_id", ev.OrderID)
		return nil
	}
	h.invalidate(ctx, ev.OrderID)
	return h.publishResult(ctx, events.TopicPaymentSucceeded, events.TypePaymentSucceeded, ev.OrderID, true)
}

func (h *Handler) fail(ctx context.Context, id uuid.UUID, ev events.OrderCreated, cause error) error {
	ok, err := h.repo.SetStatus(ctx, id, order.StatusFailed)
	if err != nil {
		return err
	}
	if !ok {
		slog.Info("order already terminal, skipping", "order_id", ev.OrderID)
		return nil
	}
	h.invalidate(ctx, ev.OrderID)
	if err := h.publishResult(ctx, events.TopicPaymentFailed, events.TypePaymentFailed, ev.OrderID, false); err != nil {
		return err
	}
	return h.toDLQ(ctx, ev, cause)
}

func (h *Handler) invalidate(ctx context.Context, orderID string) {
	if err := h.cache.Invalidate(ctx, cache.OrderKey(orderID)); err != nil {
		slog.Warn("cache invalidate failed", "order_id", orderID, "err", err)
	}
}

func (h *Handler) toDLQ(ctx context.Context, ev events.OrderCreated, cause error) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	headers := map[string]string{
		"event_id":   ev.EventID,
		"event_type": events.TypeOrderCreated,
		"error":      cause.Error(),
	}
	return h.publisher.Publish(ctx, events.TopicPaymentDLQ, ev.OrderID, headers, payload)
}

func (h *Handler) publishResult(ctx context.Context, topic, evType, orderID string, success bool) error {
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
