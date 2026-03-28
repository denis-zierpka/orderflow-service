package order

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

const (
	StatusPending = "PENDING"
	StatusPaid    = "PAID"
	StatusFailed  = "PAYMENT_FAILED"
)

var ErrNotFound = errors.New("order not found")

type Order struct {
	ID          uuid.UUID
	Status      string
	AmountCents int64
	Currency    string
	CreatedAt   time.Time
}
