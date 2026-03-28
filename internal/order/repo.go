package order

import (
	"context"
	"errors"
	"fmt"

	"orderflow/internal/order/db"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repo struct {
	q *db.Queries
}

func NewRepo(pool *pgxpool.Pool) *Repo {
	return &Repo{q: db.New(pool)}
}

func toDomain(o db.Order) Order {
	return Order{
		ID:          o.ID,
		Status:      o.Status,
		AmountCents: o.AmountCents,
		Currency:    o.Currency,
		CreatedAt:   o.CreatedAt,
	}
}

// Insert saves a new order, or returns the existing one when the idempotency key
// was already used. created is false in the second case.
func (r *Repo) Insert(ctx context.Context, id uuid.UUID, amountCents int64, currency, idempotencyKey string) (o Order, created bool, err error) {
	row, err := r.q.InsertOrder(ctx, db.InsertOrderParams{
		ID:             id,
		AmountCents:    amountCents,
		Currency:       currency,
		IdempotencyKey: idempotencyKey,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		existing, err := r.q.GetOrderByIdempotencyKey(ctx, idempotencyKey)
		if err != nil {
			return Order{}, false, fmt.Errorf("get by idempotency key: %w", err)
		}
		return toDomain(existing), false, nil
	}
	if err != nil {
		return Order{}, false, fmt.Errorf("insert order: %w", err)
	}
	return toDomain(row), true, nil
}

func (r *Repo) Get(ctx context.Context, id uuid.UUID) (Order, error) {
	row, err := r.q.GetOrderByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	if err != nil {
		return Order{}, fmt.Errorf("get order: %w", err)
	}
	return toDomain(row), nil
}

// SetStatus moves a PENDING order to status. Returns false if the order was already
// terminal, which makes reprocessing safe.
func (r *Repo) SetStatus(ctx context.Context, id uuid.UUID, status string) (bool, error) {
	_, err := r.q.SetOrderStatus(ctx, db.SetOrderStatusParams{ID: id, Status: status})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("set status: %w", err)
	}
	return true, nil
}
