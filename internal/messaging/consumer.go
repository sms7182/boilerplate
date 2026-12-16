package messaging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/your-org/go-boilerplate/internal/config"
	"github.com/your-org/go-boilerplate/internal/metrics"
)

// Handler processes one message. Returning an error triggers a retry.
type Handler func(ctx context.Context, msg kafka.Message) error

// Consumer reads a topic as part of a consumer group and commits each
// message only after the handler has run (at-least-once delivery).
type Consumer struct {
	reader     *kafka.Reader
	handler    Handler
	topic      string
	maxRetries int
	log        *zap.Logger
}

func NewConsumer(cfg config.KafkaConfig, topic string, handler Handler, log *zap.Logger) *Consumer {
	maxRetries := cfg.ConsumerMaxRetry
	if maxRetries < 1 {
		maxRetries = 1
	}
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     cfg.Brokers,
			GroupID:     cfg.ConsumerGroup,
			Topic:       topic,
			MinBytes:    1,
			MaxBytes:    10e6,
			MaxWait:     500 * time.Millisecond,
			StartOffset: kafka.FirstOffset,
			Dialer:      &kafka.Dialer{ClientID: cfg.ClientID, Timeout: 10 * time.Second},
		}),
		handler:    handler,
		topic:      topic,
		maxRetries: maxRetries,
		log:        log.Named("kafka.consumer").With(zap.String("topic", topic), zap.String("group", cfg.ConsumerGroup)),
	}
}

// Run blocks until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) {
	c.log.Info("consumer started")
	defer c.log.Info("consumer stopped")

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, io.EOF) {
				return
			}
			c.log.Error("fetch message failed", zap.Error(err))
			if !sleep(ctx, time.Second) {
				return
			}
			continue
		}

		c.process(ctx, msg)

		if err := c.reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			c.log.Error("commit failed", zap.Int64("offset", msg.Offset), zap.Error(err))
		}
	}
}

func (c *Consumer) process(ctx context.Context, msg kafka.Message) {
	start := time.Now()
	defer func() { metrics.KafkaHandleDuration.WithLabelValues(c.topic).Observe(time.Since(start).Seconds()) }()

	var err error
	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		if err = c.safeHandle(ctx, msg); err == nil {
			metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "ok").Inc()
			return
		}
		c.log.Warn("handler failed",
			zap.Int("attempt", attempt), zap.Int("partition", msg.Partition),
			zap.Int64("offset", msg.Offset), zap.Error(err))
		if !sleep(ctx, time.Duration(attempt)*200*time.Millisecond) {
			return
		}
	}

	metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "error").Inc()
	// TODO: publish to a dead-letter topic here if you need one.
	c.log.Error("giving up on message",
		zap.Int("partition", msg.Partition), zap.Int64("offset", msg.Offset),
		zap.ByteString("key", msg.Key), zap.Error(err))
}

func (c *Consumer) safeHandle(ctx context.Context, msg kafka.Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return c.handler(ctx, msg)
}

func (c *Consumer) Close() error { return c.reader.Close() }

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
