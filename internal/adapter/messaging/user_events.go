package messaging

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/your-org/go-boilerplate/internal/domain"
)

// NewUserEventHandler returns the Kafka consumer handler for user events.
// Put your real side effects here (send welcome email, sync search index, ...).
// Returning an error makes the consumer retry the message.
func NewUserEventHandler(log *zap.Logger) func(context.Context, kafka.Message) error {
	log = log.Named("user.events")
	return func(ctx context.Context, msg kafka.Message) error {
		var evt domain.UserEvent
		if err := json.Unmarshal(msg.Value, &evt); err != nil {
			// A malformed message will never succeed; log and skip it.
			log.Error("invalid user event payload", zap.ByteString("value", msg.Value), zap.Error(err))
			return nil
		}

		switch evt.Type {
		case domain.EventUserCreated:
			log.Info("user created event received",
				zap.Uint("user_id", evt.User.ID),
				zap.String("email", evt.User.Email),
				zap.Int("partition", msg.Partition),
				zap.Int64("offset", msg.Offset))
			return nil
		default:
			return fmt.Errorf("unknown user event type %q", evt.Type)
		}
	}
}
