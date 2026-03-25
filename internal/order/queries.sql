-- name: InsertOrder :one
INSERT INTO orders (id, status, amount_cents, currency, idempotency_key)
VALUES ($1, 'PENDING', $2, $3, $4)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *;

-- name: GetOrderByID :one
SELECT * FROM orders WHERE id = $1;

-- name: GetOrderByIdempotencyKey :one
SELECT * FROM orders WHERE idempotency_key = $1;

-- name: SetOrderStatus :one
UPDATE orders
SET status = $2, updated_at = now()
WHERE id = $1 AND status = 'PENDING'
RETURNING *;
