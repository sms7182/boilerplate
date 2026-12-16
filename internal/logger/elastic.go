package logger

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esutil"

	"github.com/your-org/go-boilerplate/internal/config"
)

// elasticWriter implements zapcore.WriteSyncer. Each zap entry (one JSON
// document) is queued to a BulkIndexer, which flushes in the background.
// Indices are daily: <prefix>-YYYY.MM.DD, so a Kibana data view of
// "<prefix>-*" picks them all up.
type elasticWriter struct {
	indexer esutil.BulkIndexer
	prefix  string
}

func newElasticWriter(cfg config.ElasticConfig) (*elasticWriter, error) {
	client, err := elasticsearch.NewClient(elasticsearch.Config{
		Addresses: cfg.Addresses,
		Username:  cfg.Username,
		Password:  cfg.Password,
	})
	if err != nil {
		return nil, fmt.Errorf("create elasticsearch client: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := client.Info(client.Info.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("ping elasticsearch: %w", err)
	}
	_ = res.Body.Close()
	if res.IsError() {
		return nil, fmt.Errorf("ping elasticsearch: %s", res.Status())
	}

	bi, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Client:        client,
		NumWorkers:    1,
		FlushBytes:    1 << 20, // 1 MiB
		FlushInterval: 2 * time.Second,
		OnError: func(_ context.Context, err error) {
			fmt.Fprintf(os.Stderr, "elastic bulk indexer error: %v\n", err)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create bulk indexer: %w", err)
	}

	return &elasticWriter{indexer: bi, prefix: cfg.IndexPrefix}, nil
}

func (w *elasticWriter) Write(p []byte) (int, error) {
	// zap reuses its buffer after Write returns, so copy it.
	doc := make([]byte, len(p))
	copy(doc, p)

	err := w.indexer.Add(context.Background(), esutil.BulkIndexerItem{
		Action: "create",
		Index:  w.prefix + "-" + time.Now().UTC().Format("2006.01.02"),
		Body:   bytes.NewReader(doc),
		OnFailure: func(_ context.Context, _ esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
			if err != nil {
				fmt.Fprintf(os.Stderr, "elastic log index failed: %v\n", err)
				return
			}
			fmt.Fprintf(os.Stderr, "elastic log index failed: %s: %s\n", res.Error.Type, res.Error.Reason)
		},
	})
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *elasticWriter) Sync() error { return nil }

func (w *elasticWriter) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.indexer.Close(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "close elastic bulk indexer: %v\n", err)
	}
}
