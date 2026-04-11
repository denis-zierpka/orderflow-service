package kafka

import (
	"context"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type Producer struct {
	w *kafka.Writer
}

func NewProducer(brokers []string) *Producer {
	return &Producer{
		w: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
		},
	}
}

func (p *Producer) Publish(ctx context.Context, topic, key string, headers map[string]string, value []byte) error {
	if headers == nil {
		headers = map[string]string{}
	}
	// carry the trace context across the broker
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))

	h := make([]kafka.Header, 0, len(headers))
	for k, v := range headers {
		h = append(h, kafka.Header{Key: k, Value: []byte(v)})
	}
	return p.w.WriteMessages(ctx, kafka.Message{
		Topic:   topic,
		Key:     []byte(key),
		Value:   value,
		Headers: h,
	})
}

func (p *Producer) Close() error {
	return p.w.Close()
}
