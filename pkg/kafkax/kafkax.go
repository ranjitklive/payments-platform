// Package kafkax is a thin wrapper over kafka-go for JSON events.
package kafkax

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

func Brokers(csv string) []string { return strings.Split(csv, ",") }

type Producer struct{ w *kafka.Writer }

func NewProducer(brokers []string) *Producer {
	return &Producer{w: &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{}, // same account -> same partition -> ordered
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
	}}
}

func (p *Producer) Publish(ctx context.Context, topic, key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return p.w.WriteMessages(ctx, kafka.Message{Topic: topic, Key: []byte(key), Value: b})
}

func (p *Producer) Close() error { return p.w.Close() }

// Consume blocks, calling handle for each message. A message is committed
// only after handle returns nil, giving at-least-once delivery; handlers
// must therefore be idempotent. Failed messages are retried with backoff.
func Consume(ctx context.Context, brokers []string, group, topic string, handle func(context.Context, []byte) error) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		GroupID:     group,
		Topic:       topic,
		MinBytes:    1,
		MaxBytes:    1 << 20,
		StartOffset: kafka.FirstOffset,
	})
	defer r.Close()

	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		for attempt := 1; ; attempt++ {
			err := handle(ctx, m.Value)
			if err == nil {
				break
			}
			slog.Error("handler failed", "topic", topic, "attempt", attempt, "err", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(min(time.Duration(attempt)*500*time.Millisecond, 10*time.Second)):
			}
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			return err
		}
	}
}
