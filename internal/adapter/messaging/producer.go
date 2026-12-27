// Package messaging is the Kafka adapter: producer, batch consumer, consumer
// position and health check.
package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"zion/internal/config"
	"zion/internal/domain"
	"zion/internal/metrics"
)

type Producer struct {
	writer *kafka.Writer
	topic  string
	log    *zap.Logger
}

func NewProducer(cfg config.KafkaConfig, log *zap.Logger) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(cfg.Brokers...),
			Balancer:               &kafka.Hash{}, // same capacity -> same partition
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
			BatchSize:              500,
			BatchTimeout:           2 * time.Millisecond, // every reservation waits for this
			// No silent retries in the background: the caller retries with
			// the same request id, and a late event would only be dropped.
			MaxAttempts:  1,
			ReadTimeout:  time.Second,
			WriteTimeout: time.Second,
			Transport:    &kafka.Transport{ClientID: cfg.ClientID, DialTimeout: time.Second},
		},
		topic: cfg.CapacityTopic,
		log:   log.Named("kafka.producer"),
	}
}

// PublishCapacityEvent returns once Kafka has stored the event.
func (p *Producer) PublishCapacityEvent(ctx context.Context, e domain.CapacityEvent) error {
	value, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	err = p.writer.WriteMessages(ctx, kafka.Message{
		Topic: p.topic,
		Key:   strconv.AppendUint(nil, e.CapacityID, 10),
		Value: value,
		Time:  e.OccurredAt,
	})
	status := "ok"
	if err != nil {
		status = "error"
		p.log.Warn("publish failed", zap.Uint64("capacity_id", e.CapacityID), zap.String("request_id", e.RequestID), zap.Error(err))
	}
	metrics.KafkaMessagesProduced.WithLabelValues(p.topic, status).Inc()
	return err
}

func (p *Producer) Close() error { return p.writer.Close() }
