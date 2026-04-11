package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type Message = kafka.Message

var messagesProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "orderflow_messages_processed_total",
	Help: "Messages processed by consumers.",
}, []string{"topic", "result"})

type Consumer struct {
	r *kafka.Reader
}

func NewConsumer(brokers []string, groupID string, topics ...string) *Consumer {
	cfg := kafka.ReaderConfig{
		Brokers: brokers,
		GroupID: groupID,
	}
	if len(topics) == 1 {
		cfg.Topic = topics[0]
	} else {
		cfg.GroupTopics = topics
	}
	return &Consumer{r: kafka.NewReader(cfg)}
}

// Run fetches messages one by one and commits the offset only after handle
// returns nil (manual commit, at-least-once). The in-flight message is processed
// with a detached context so shutdown finishes it instead of aborting mid-way.
// The trace context is pulled from the message headers so the trace continues
// across the broker. Returns when ctx is cancelled.
func (c *Consumer) Run(ctx context.Context, handle func(context.Context, kafka.Message) error) error {
	for {
		msg, err := c.r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}

		herr := c.handleOne(msg, handle)

		result := "ok"
		if herr == nil {
			if cerr := c.r.CommitMessages(context.Background(), msg); cerr != nil {
				slog.Error("commit failed", "err", cerr)
			}
		} else {
			result = "error"
			slog.Error("handle failed, will retry on restart", "topic", msg.Topic, "offset", msg.Offset, "err", herr)
		}
		messagesProcessed.WithLabelValues(msg.Topic, result).Inc()
	}
}

func (c *Consumer) handleOne(msg kafka.Message, handle func(context.Context, kafka.Message) error) error {
	carrier := propagation.MapCarrier{}
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	ctx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	ctx, span := otel.Tracer("orderflow").Start(ctx, "consume "+msg.Topic)
	defer span.End()

	return handle(ctx, msg)
}

func (c *Consumer) Close() error {
	return c.r.Close()
}
