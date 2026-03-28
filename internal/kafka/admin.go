package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// EnsureTopics creates the given topics up front so producers don't race with
// lazy auto-creation (the first write to a missing topic otherwise fails).
func EnsureTopics(ctx context.Context, brokers []string, topics ...string) error {
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}

	configs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		configs = append(configs, kafka.TopicConfig{Topic: t, NumPartitions: 3, ReplicationFactor: 1})
	}

	resp, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: configs})
	if err != nil {
		return err
	}
	for t, e := range resp.Errors {
		var kerr kafka.Error
		if errors.As(e, &kerr) && kerr == kafka.TopicAlreadyExists {
			continue
		}
		if e != nil {
			return fmt.Errorf("create topic %s: %w", t, e)
		}
	}
	return nil
}
