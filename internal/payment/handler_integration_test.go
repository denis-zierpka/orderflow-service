//go:build integration

package payment_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"os"
	"sync"
	"testing"
	"time"

	"orderflow/internal/cache"
	"orderflow/internal/events"
	"orderflow/internal/idempotency"
	"orderflow/internal/kafka"
	"orderflow/internal/order"
	"orderflow/internal/payment"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/redis/go-redis/v9"
	tcpg "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

var (
	testPool  *pgxpool.Pool
	testRedis *redis.Client
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	pg, err := tcpg.Run(ctx, "postgres:17",
		tcpg.WithDatabase("orderflow"),
		tcpg.WithUsername("orderflow"),
		tcpg.WithPassword("orderflow"),
		tcpg.BasicWaitStrategies(),
	)
	if err != nil {
		log.Fatalf("start postgres: %v", err)
	}
	connStr, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Fatalf("conn string: %v", err)
	}
	db, err := sql.Open("pgx", connStr)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	if err := goose.SetDialect("postgres"); err != nil {
		log.Fatalf("goose dialect: %v", err)
	}
	if err := goose.Up(db, "../../migrations"); err != nil {
		log.Fatalf("migrate: %v", err)
	}
	db.Close()
	testPool, _ = pgxpool.New(ctx, connStr)

	rc, err := tcredis.Run(ctx, "redis:7")
	if err != nil {
		log.Fatalf("start redis: %v", err)
	}
	url, _ := rc.ConnectionString(ctx)
	opt, _ := redis.ParseURL(url)
	testRedis = redis.NewClient(opt)

	code := m.Run()

	testPool.Close()
	testRedis.Close()
	pg.Terminate(ctx)
	rc.Terminate(ctx)
	os.Exit(code)
}

type fakePublisher struct {
	mu   sync.Mutex
	msgs map[string]int
}

func (f *fakePublisher) Publish(ctx context.Context, topic, key string, headers map[string]string, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.msgs == nil {
		f.msgs = map[string]int{}
	}
	f.msgs[topic]++
	return nil
}

func (f *fakePublisher) count(topic string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.msgs[topic]
}

type fakeCharger struct{ err error }

func (c fakeCharger) Charge(ctx context.Context, orderID string, amountCents int64) error {
	return c.err
}

func newHandler(pub payment.Publisher, charger payment.Charger) *payment.Handler {
	return payment.NewHandler(
		order.NewRepo(testPool),
		idempotency.NewStore(testRedis, time.Hour),
		pub,
		charger,
		cache.New(testRedis, time.Minute),
	)
}

func pendingOrder(t *testing.T) order.Order {
	t.Helper()
	o, _, err := order.NewRepo(testPool).Insert(context.Background(), uuid.New(), 100, "USD", uuid.NewString())
	if err != nil {
		t.Fatalf("insert order: %v", err)
	}
	return o
}

func orderCreatedMsg(o order.Order) kafka.Message {
	ev := events.OrderCreated{
		EventID:     uuid.NewString(),
		OrderID:     o.ID.String(),
		AmountCents: o.AmountCents,
		Currency:    o.Currency,
		OccurredAt:  time.Now().UTC(),
	}
	val, _ := json.Marshal(ev)
	return kafka.Message{Value: val}
}

func TestHandlePaysOrder(t *testing.T) {
	ctx := context.Background()
	repo := order.NewRepo(testPool)
	o := pendingOrder(t)
	pub := &fakePublisher{}

	if err := newHandler(pub, fakeCharger{}).Handle(ctx, orderCreatedMsg(o)); err != nil {
		t.Fatalf("handle: %v", err)
	}

	got, _ := repo.Get(ctx, o.ID)
	if got.Status != order.StatusPaid {
		t.Errorf("status %q, want PAID", got.Status)
	}
	if pub.count(events.TopicPaymentSucceeded) != 1 {
		t.Errorf("payment.succeeded count %d, want 1", pub.count(events.TopicPaymentSucceeded))
	}
	if pub.count(events.TopicPaymentDLQ) != 0 {
		t.Errorf("DLQ count %d, want 0", pub.count(events.TopicPaymentDLQ))
	}
}

func TestHandleFailsToDLQ(t *testing.T) {
	ctx := context.Background()
	repo := order.NewRepo(testPool)
	o := pendingOrder(t)
	pub := &fakePublisher{}

	if err := newHandler(pub, fakeCharger{err: errors.New("boom")}).Handle(ctx, orderCreatedMsg(o)); err != nil {
		t.Fatalf("handle: %v", err)
	}

	got, _ := repo.Get(ctx, o.ID)
	if got.Status != order.StatusFailed {
		t.Errorf("status %q, want PAYMENT_FAILED", got.Status)
	}
	if pub.count(events.TopicPaymentFailed) != 1 {
		t.Errorf("payment.failed count %d, want 1", pub.count(events.TopicPaymentFailed))
	}
	if pub.count(events.TopicPaymentDLQ) != 1 {
		t.Errorf("DLQ count %d, want 1", pub.count(events.TopicPaymentDLQ))
	}
}

func TestHandleDuplicateProcessesOnce(t *testing.T) {
	ctx := context.Background()
	repo := order.NewRepo(testPool)
	o := pendingOrder(t)
	pub := &fakePublisher{}
	h := newHandler(pub, fakeCharger{})

	msg := orderCreatedMsg(o)
	if err := h.Handle(ctx, msg); err != nil {
		t.Fatalf("first handle: %v", err)
	}
	if err := h.Handle(ctx, msg); err != nil {
		t.Fatalf("second handle: %v", err)
	}

	got, _ := repo.Get(ctx, o.ID)
	if got.Status != order.StatusPaid {
		t.Errorf("status %q, want PAID", got.Status)
	}
	if pub.count(events.TopicPaymentSucceeded) != 1 {
		t.Errorf("payment.succeeded count %d, want 1 (duplicate not deduped)", pub.count(events.TopicPaymentSucceeded))
	}
}
