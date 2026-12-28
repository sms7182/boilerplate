package messaging

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"zion/internal/config"
	"zion/internal/metrics"
)

const (
	batchSize  = 500
	batchWait  = 20 * time.Millisecond // how long to collect more after the first message
	maxBackoff = 5 * time.Second
)

// BatchHandler stores a batch. On an error the same batch is tried again.
type BatchHandler func(ctx context.Context, msgs []kafka.Message) error

// Consumer reads a topic in batches and commits a batch only after the handler
// stored it. It never skips a batch: while MySQL is down it keeps trying, and
// Kafka keeps the rest.
type Consumer struct {
	reader  *kafka.Reader
	handler BatchHandler
	topic   string
	log     *zap.Logger
}

func NewConsumer(cfg config.KafkaConfig, topic string, handler BatchHandler, log *zap.Logger) *Consumer {
	log = log.Named("kafka.consumer").With(zap.String("topic", topic), zap.String("group", cfg.ConsumerGroup))
	readerLog := log.Named("reader").Sugar()
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:       cfg.Brokers,
			GroupID:       cfg.ConsumerGroup,
			Topic:         topic,
			QueueCapacity: 2 * batchSize,
			MinBytes:      1,
			MaxBytes:      10e6,
			MaxWait:       500 * time.Millisecond,
			StartOffset:   kafka.FirstOffset,
			// Picks up partitions that are added later.
			WatchPartitionChanges: true,
			Logger:                kafka.LoggerFunc(readerLog.Debugf),
			ErrorLogger:           kafka.LoggerFunc(readerLog.Warnf),
			Dialer:                &kafka.Dialer{ClientID: cfg.ClientID, Timeout: 10 * time.Second},
		}),
		handler: handler,
		topic:   topic,
		log:     log,
	}
}

// Run blocks until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) {
	c.log.Info("consumer started")
	defer c.log.Info("consumer stopped")

	for ctx.Err() == nil {
		first, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				c.log.Error("fetch message failed", zap.Error(err))
				sleep(ctx, time.Second)
			}
			continue
		}
		batch := c.collect(ctx, first)

		start := time.Now()
		c.untilOK(ctx, "store batch", func() error { return c.handler(ctx, batch) })
		if ctx.Err() != nil {
			return // not committed, so it is read again after the restart
		}
		metrics.KafkaHandleDuration.WithLabelValues(c.topic).Observe(time.Since(start).Seconds())
		metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "ok").Add(float64(len(batch)))
		c.untilOK(ctx, "commit", func() error { return c.reader.CommitMessages(ctx, batch...) })
	}
}

func (c *Consumer) collect(ctx context.Context, first kafka.Message) []kafka.Message {
	ctx, cancel := context.WithTimeout(ctx, batchWait)
	defer cancel()
	batch := []kafka.Message{first}
	for len(batch) < batchSize {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			break
		}
		batch = append(batch, msg)
	}
	return batch
}

func (c *Consumer) untilOK(ctx context.Context, what string, fn func() error) {
	backoff := 100 * time.Millisecond
	for {
		err := safely(fn)
		if err == nil || ctx.Err() != nil {
			return
		}
		metrics.KafkaMessagesConsumed.WithLabelValues(c.topic, "error").Inc()
		c.log.Error(what+" failed, trying again", zap.Duration("in", backoff), zap.Error(err))
		if !sleep(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func safely(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return fn()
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
