package sync

import (
	"context"
	"fmt"
)

type SourceReader interface {
	FetchByEntity(ctx context.Context, entity string) ([]Record, error)
}

type GraphWriter interface {
	UpsertBatch(ctx context.Context, entity string, records []Record) error
}

type Record struct {
	ID    string
	Props map[string]any
}

type Service struct {
	source SourceReader
	graph  GraphWriter
}

func NewService(source SourceReader, graph GraphWriter) *Service {
	return &Service{
		source: source,
		graph:  graph,
	}
}

func (s *Service) SyncEntity(ctx context.Context, entity string) (int, error) {
	if entity == "" {
		return 0, fmt.Errorf("entity is required")
	}
	records, err := s.source.FetchByEntity(ctx, entity)
	if err != nil {
		return 0, fmt.Errorf("failed to fetch records for entity %s: %w", entity, err)
	}

	err = s.graph.UpsertBatch(ctx, entity, records)
	if err != nil {
		return 0, fmt.Errorf("failed to upsert records for entity %s: %w", entity, err)
	}

	return len(records), nil
}
