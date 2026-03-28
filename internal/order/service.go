package order

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	orderv1 "orderflow/gen/order/v1"
	"orderflow/internal/events"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Publisher interface {
	Publish(ctx context.Context, topic, key string, headers map[string]string, value []byte) error
}

type Service struct {
	orderv1.UnimplementedOrderServiceServer
	repo      *Repo
	publisher Publisher
}

func NewService(repo *Repo, publisher Publisher) *Service {
	return &Service{repo: repo, publisher: publisher}
}

func (s *Service) CreateOrder(ctx context.Context, req *orderv1.CreateOrderRequest) (*orderv1.CreateOrderResponse, error) {
	if req.AmountCents <= 0 {
		return nil, status.Error(codes.InvalidArgument, "amount_cents must be positive")
	}
	if req.Currency == "" {
		return nil, status.Error(codes.InvalidArgument, "currency is required")
	}

	idemKey := req.IdempotencyKey
	if idemKey == "" {
		idemKey = uuid.NewString()
	}

	ord, created, err := s.repo.Insert(ctx, uuid.New(), req.AmountCents, req.Currency, idemKey)
	if err != nil {
		slog.Error("create order failed", "err", err)
		return nil, status.Error(codes.Internal, "internal error")
	}

	if created {
		// Published after commit, so a broker failure here loses the event and
		// leaves the order PENDING. A transactional outbox would close that gap.
		if err := s.publishOrderCreated(ctx, ord); err != nil {
			slog.Error("publish order.created failed", "order_id", ord.ID, "err", err)
		}
	}

	return &orderv1.CreateOrderResponse{Order: toProto(ord)}, nil
}

func (s *Service) GetOrder(ctx context.Context, req *orderv1.GetOrderRequest) (*orderv1.GetOrderResponse, error) {
	id, err := uuid.Parse(req.Id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid order id")
	}

	ord, err := s.repo.Get(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return nil, status.Error(codes.NotFound, "order not found")
	}
	if err != nil {
		slog.Error("get order failed", "err", err)
		return nil, status.Error(codes.Internal, "internal error")
	}

	return &orderv1.GetOrderResponse{Order: toProto(ord)}, nil
}

func (s *Service) publishOrderCreated(ctx context.Context, ord Order) error {
	ev := events.OrderCreated{
		EventID:     uuid.NewString(),
		OrderID:     ord.ID.String(),
		AmountCents: ord.AmountCents,
		Currency:    ord.Currency,
		OccurredAt:  time.Now().UTC(),
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	headers := map[string]string{
		"event_id":   ev.EventID,
		"event_type": events.TypeOrderCreated,
	}
	return s.publisher.Publish(ctx, events.TopicOrderCreated, ev.OrderID, headers, payload)
}

func toProto(o Order) *orderv1.Order {
	return &orderv1.Order{
		Id:          o.ID.String(),
		Status:      o.Status,
		AmountCents: o.AmountCents,
		Currency:    o.Currency,
		CreatedAt:   o.CreatedAt.UTC().Format(time.RFC3339),
	}
}
