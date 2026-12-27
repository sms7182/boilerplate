// Package messaging contains the Kafka producer, consumer and health check.
package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/your-org/go-boilerplate/internal/config"
	"github.com/your-org/go-boilerplate/internal/metrics"
)

type Producer struct {
	writer *kafka.Writer
	log    *zap.Logger
}

func NewProducer(cfg config.KafkaConfig, log *zap.Logger) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(cfg.Brokers...),
			Balancer:               &kafka.Hash{}, // same key -> same partition (ordering per key)
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
			BatchTimeout:           10 * time.Millisecond,
			WriteTimeout:           10 * time.Second,
			Transport:              &kafka.Transport{ClientID: cfg.ClientID},
		},
		log: log.Named("kafka.producer"),
	}
}

// Publish sends one message synchronously.
func (p *Producer) Publish(ctx context.Context, topic string, key, value []byte, headers ...kafka.Header) error {
	err := p.writer.WriteMessages(ctx, kafka.Message{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: headers,
		Time:    time.Now().UTC(),
	})
	status := "ok"
	if err != nil {
		status = "error"
		p.log.Error("publish failed", zap.String("topic", topic), zap.ByteString("key", key), zap.Error(err))
	}
	metrics.KafkaMessagesProduced.WithLabelValues(topic, status).Inc()
	return err
}

// PublishJSON marshals v and publishes it.
func (p *Producer) PublishJSON(ctx context.Context, topic, key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal kafka payload: %w", err)
	}
	return p.Publish(ctx, topic, []byte(key), b)
}

func (p *Producer) Close() error { return p.writer.Close() }
