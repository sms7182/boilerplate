package messaging

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"zion/internal/config"
)

// Position compares the end of the topic with what the consumer group has
// committed.
type Position struct {
	client *kafka.Client
	cfg    config.KafkaConfig
}

func NewPosition(cfg config.KafkaConfig) *Position {
	return &Position{
		client: &kafka.Client{
			Addr: kafka.TCP(cfg.Brokers...), Timeout: 3 * time.Second,
			// The default keeps "unknown topic" answers for 6 s.
			Transport: &kafka.Transport{ClientID: cfg.ClientID, MetadataTTL: time.Second},
		},
		cfg: cfg,
	}
}

// End returns the end offset of every partition that has messages.
func (p *Position) End(ctx context.Context) (map[int]int64, error) {
	topic := p.cfg.CapacityTopic
	meta, err := p.client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return nil, err
	}
	var asks []kafka.OffsetRequest
	for _, t := range meta.Topics {
		if t.Error != nil {
			return nil, fmt.Errorf("topic %s: %w", topic, t.Error)
		}
		for _, part := range t.Partitions {
			asks = append(asks, kafka.FirstOffsetOf(part.ID), kafka.LastOffsetOf(part.ID))
		}
	}
	if len(asks) == 0 {
		return nil, fmt.Errorf("topic %s has no partitions", topic)
	}
	res, err := p.client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{topic: asks}})
	if err != nil {
		return nil, err
	}
	end := map[int]int64{}
	for _, o := range res.Topics[topic] {
		if o.Error != nil {
			return nil, fmt.Errorf("partition %d: %w", o.Partition, o.Error)
		}
		if o.LastOffset > o.FirstOffset {
			end[o.Partition] = o.LastOffset
		}
	}
	return end, nil
}

// Reached reports whether the group committed everything before end.
func (p *Position) Reached(ctx context.Context, end map[int]int64) (bool, error) {
	if len(end) == 0 {
		return true, nil
	}
	parts := make([]int, 0, len(end))
	for part := range end {
		parts = append(parts, part)
	}
	topic := p.cfg.CapacityTopic
	res, err := p.client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: p.cfg.ConsumerGroup, Topics: map[string][]int{topic: parts},
	})
	if err != nil {
		return false, err
	}
	if res.Error != nil {
		return false, res.Error
	}
	seen := 0
	for _, o := range res.Topics[topic] {
		if o.Error != nil {
			return false, o.Error
		}
		if o.CommittedOffset < end[o.Partition] { // -1 = nothing committed yet
			return false, nil
		}
		seen++
	}
	return seen == len(end), nil
}
