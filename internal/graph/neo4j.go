// Package graph wraps the official Neo4j Go driver
// (github.com/neo4j/neo4j-go-driver/v6).
package graph

import (
	"context"
	"fmt"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	neo4jconfig "github.com/neo4j/neo4j-go-driver/v6/neo4j/config"
	"go.uber.org/zap"

	"github.com/your-org/go-boilerplate/internal/config"
)

const (
	connectAttempts = 10
	connectBackoff  = 3 * time.Second
)

type Neo4j struct {
	driver   neo4j.Driver
	database string
}

// NewNeo4j creates the driver and waits until the server answers, retrying
// while Neo4j starts up (it takes a while under docker-compose).
// It stops immediately on Ctrl+C (ctx cancelled).
func NewNeo4j(ctx context.Context, cfg config.Neo4jConfig, log *zap.Logger) (*Neo4j, error) {
	driver, err := neo4j.NewDriver(cfg.URI,
		neo4j.BasicAuth(cfg.Username, cfg.Password, ""),
		func(c *neo4jconfig.Config) {
			c.MaxConnectionPoolSize = cfg.MaxConnectionPoolSize
			c.ConnectionAcquisitionTimeout = cfg.ConnectionAcquisitionTimeout
			c.MaxConnectionLifetime = cfg.MaxConnectionLifetime
		})
	if err != nil {
		return nil, fmt.Errorf("create neo4j driver %s: %w", cfg.URI, err)
	}

	var lastErr error
	for attempt := 1; attempt <= connectAttempts; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		lastErr = driver.VerifyConnectivity(pingCtx)
		cancel()
		if lastErr == nil {
			return &Neo4j{driver: driver, database: cfg.Database}, nil
		}
		if neo4j.IsNeo4jError(lastErr) { // server answered with an error, e.g. bad credentials
			break
		}
		log.Warn("neo4j not ready, retrying", zap.Int("attempt", attempt), zap.Error(lastErr))
		select {
		case <-ctx.Done():
			_ = driver.Close(context.Background())
			return nil, fmt.Errorf("connect neo4j: %w", ctx.Err())
		case <-time.After(connectBackoff):
		}
	}
	_ = driver.Close(context.Background())
	return nil, fmt.Errorf("connect neo4j %s: %w (check NEO4J_* in .env)", cfg.URI, lastErr)
}

// ExecuteQuery runs one Cypher query in a managed transaction against the
// configured database and returns all records. Use ExecuteRead for queries
// that only read, so a cluster can route them to a reader.
//
//	res, err := g.ExecuteQuery(ctx, "MERGE (u:User {id: $id}) RETURN u", map[string]any{"id": 1})
func (n *Neo4j) ExecuteQuery(ctx context.Context, cypher string, params map[string]any) (*neo4j.EagerResult, error) {
	return neo4j.ExecuteQuery(ctx, n.driver, cypher, params, neo4j.EagerResultTransformer,
		neo4j.ExecuteQueryWithDatabase(n.database))
}

// ExecuteRead is ExecuteQuery routed to readers.
func (n *Neo4j) ExecuteRead(ctx context.Context, cypher string, params map[string]any) (*neo4j.EagerResult, error) {
	return neo4j.ExecuteQuery(ctx, n.driver, cypher, params, neo4j.EagerResultTransformer,
		neo4j.ExecuteQueryWithDatabase(n.database), neo4j.ExecuteQueryWithReadersRouting())
}

// Ping is used by the health check.
func (n *Neo4j) Ping(ctx context.Context) error {
	return n.driver.VerifyConnectivity(ctx)
}

// Driver exposes the raw driver for sessions, explicit transactions, etc.
func (n *Neo4j) Driver() neo4j.Driver { return n.driver }

// Database is the database name queries run against.
func (n *Neo4j) Database() string { return n.database }

func (n *Neo4j) Close(ctx context.Context) error { return n.driver.Close(ctx) }
