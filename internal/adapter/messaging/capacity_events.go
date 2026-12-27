package messaging

import (
	"context"
	"encoding/json"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"zion/internal/domain"
)

// EventApplier stores events; repeated events must change nothing.
type EventApplier interface {
	Apply(ctx context.Context, events []domain.CapacityEvent) (dropped int, err error)
}

// NewCapacityEventHandler logs the transactions of a batch and updates
// reserved_capacity.
func NewCapacityEventHandler(store EventApplier, log *zap.Logger) BatchHandler {
	log = log.Named("capacity.events")
	return func(ctx context.Context, msgs []kafka.Message) error {
		events := make([]domain.CapacityEvent, 0, len(msgs))
		for _, m := range msgs {
			var e domain.CapacityEvent
			if err := json.Unmarshal(m.Value, &e); err != nil || !e.Valid() {
				// Not written by Zion. It can never succeed, so skip it.
				log.Error("invalid event skipped", zap.Int("partition", m.Partition), zap.Int64("offset", m.Offset),
					zap.ByteString("value", m.Value), zap.Error(err))
				continue
			}
			events = append(events, e)
		}
		if len(events) == 0 {
			return nil
		}
		dropped, err := store.Apply(ctx, events)
		if err == nil && dropped > 0 {
			log.Warn("late events dropped, their callers were told to try again", zap.Int("count", dropped))
		}
		return err
	}
}
