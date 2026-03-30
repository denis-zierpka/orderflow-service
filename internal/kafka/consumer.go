package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

type Message = kafka.Message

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
// Returns when ctx is cancelled.
func (c *Consumer) Run(ctx context.Context, handle func(context.Context, kafka.Message) error) error {
	for {
		msg, err := c.r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}

		wctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		herr := handle(wctx, msg)
		if herr == nil {
			if cerr := c.r.CommitMessages(context.Background(), msg); cerr != nil {
				slog.Error("commit failed", "err", cerr)
			}
		} else {
			slog.Error("handle failed, will retry on restart", "topic", msg.Topic, "offset", msg.Offset, "err", herr)
		}
		cancel()
	}
}

func (c *Consumer) Close() error {
	return c.r.Close()
}
