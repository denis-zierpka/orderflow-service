package events

import "time"

const (
	TopicOrderCreated     = "order.created"
	TopicPaymentSucceeded = "payment.succeeded"
	TopicPaymentFailed    = "payment.failed"
	TopicPaymentDLQ       = "order.payment.DLQ"
)

const (
	TypeOrderCreated     = "OrderCreated"
	TypePaymentSucceeded = "PaymentSucceeded"
	TypePaymentFailed    = "PaymentFailed"
)

type OrderCreated struct {
	EventID     string    `json:"event_id"`
	OrderID     string    `json:"order_id"`
	AmountCents int64     `json:"amount_cents"`
	Currency    string    `json:"currency"`
	OccurredAt  time.Time `json:"occurred_at"`
}

type PaymentResult struct {
	EventID    string    `json:"event_id"`
	OrderID    string    `json:"order_id"`
	Success    bool      `json:"success"`
	OccurredAt time.Time `json:"occurred_at"`
}
