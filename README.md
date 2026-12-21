# Go Boilerplate

Production-style starter for a Go API service:

| Concern            | Library / tool                                  |
|--------------------|-------------------------------------------------|
| HTTP API           | [gin](https://github.com/gin-gonic/gin)         |
| ORM / DB           | [GORM](https://gorm.io) + MySQL 8               |
| Cache              | [go-redis v9](https://github.com/redis/go-redis) — **optional** |
| Messaging          | [kafka-go](https://github.com/segmentio/kafka-go) producer + consumer group — **optional** |
| Graph DB           | [neo4j-go-driver v6](https://github.com/neo4j/neo4j-go-driver) (official) — **optional** |
| CDC                | [Debezium](https://debezium.io) MySQL connector on Kafka Connect → Kafka topics `mysql.app.<table>` |
| Logging            | [zap](https://github.com/uber-go/zap) → stdout + Elasticsearch (view in Kibana / Grafana) |
| Metrics            | Prometheus client → Prometheus → Grafana (dashboard pre-provisioned) |
| Health checks      | `/health/live`, `/health/ready` (MySQL, Redis, Neo4j, Kafka) |

## Quick start

```bash
cp .env.example .env
go mod tidy                # creates go.sum

# Option A: everything in Docker
make up

# Option B: infra in Docker, app on your machine (faster dev loop)
make infra
make run
```

| URL                                   | What                                  |
|---------------------------------------|---------------------------------------|
| http://localhost:8080/api/v1/users    | Example API                           |
| http://localhost:8080/health/ready    | Readiness (dependency checks)         |
| http://localhost:8080/metrics         | Prometheus metrics                    |
| http://localhost:3000                 | Grafana (admin / admin) → *Go Boilerplate* folder |
| http://localhost:9090                 | Prometheus                            |
| http://localhost:5601                 | Kibana — create data view `app-logs-*`, time field `@timestamp` |
| http://localhost:8090                 | Kafka UI                              |
| http://localhost:8083/connectors      | Debezium (Kafka Connect REST); connector also visible in Kafka UI |
| http://localhost:7474                 | Neo4j Browser (neo4j / neo4jpassword) |

Try it:

```bash
curl -X POST localhost:8080/api/v1/users -H 'Content-Type: application/json' \
     -d '{"name":"Ada","email":"ada@example.com"}'
curl localhost:8080/api/v1/users/1      # 2nd call is served from Redis
curl localhost:8080/health/ready
```

Creating a user publishes a `user.created` event to `user.events`; the consumer in the same process logs it.

## Turning Redis / Kafka / Neo4j on and off

Both are controlled by env vars, and **`cmd/api/main.go` only wires what is enabled**:

```env
REDIS_ENABLED=false           # no Redis client, no cache, no redis health check
KAFKA_ENABLED=false           # no producer, no consumer, no kafka health check
KAFKA_CONSUMER_ENABLED=false  # keep the producer, don't run consumers
ELASTIC_ENABLED=false         # stdout logs only
NEO4J_ENABLED=false           # no Neo4j driver, no neo4j health check (default when unset)
```

In `main.go` the pattern is:

```go
var userOpts []user.Option

if cfg.Redis.Enabled {
    rdb, err := cache.NewRedis(cfg.Redis)
    ...
    healthChecks.Register("redis", rdb.Ping)
    userOpts = append(userOpts, user.WithCache(rdb, 5*time.Minute))
}

if cfg.Kafka.Enabled {
    producer := messaging.NewProducer(cfg.Kafka, log)
    healthChecks.Register("kafka", ...)
    userOpts = append(userOpts, user.WithPublisher(producer, cfg.Kafka.UserEventsTopic))
    if cfg.Kafka.ConsumerEnabled { consumers = append(consumers, messaging.NewConsumer(...)) }
}

userSvc := user.NewService(repo, log, userOpts...)
```

Services take Redis/Kafka through small interfaces + functional options, so a disabled dependency is just an option that isn't passed.

## Project layout

```
cmd/api/main.go                 wiring, optional deps, graceful shutdown
internal/
  config/                       env/.env loading + validation
  logger/                       zap + async Elasticsearch bulk writer
  database/                     GORM MySQL connection (retry, pool, zap-backed GORM logs)
  cache/                        Redis wrapper
  graph/                        Neo4j driver wrapper (connect with retry, ExecuteQuery/ExecuteRead, health ping)
  messaging/                    Kafka producer, consumer (retry + metrics), topic creation, health ping
  metrics/                      Prometheus metric definitions
  health/                       health-check registry + /live /ready handlers
  server/                       gin router
  server/middleware/            request-id, access log, metrics, panic recovery
  user/                         example module: model → repository → service → handler (+ Kafka event handler)
deployments/
  prometheus/prometheus.yml
  grafana/provisioning/         Prometheus + Elasticsearch datasources, dashboard provider
  grafana/dashboards/           Service overview dashboard
  debezium/                     MySQL CDC connector config + init script (CDC user, connector registration)
docker-compose.yml              MySQL, Redis, Neo4j, Kafka (KRaft), Kafka UI, Debezium, ES, Kibana, Prometheus, Grafana, app
```

## Neo4j

`internal/graph` wraps the official driver. When `NEO4J_ENABLED=true`, `main.go` connects (retrying while Neo4j boots), registers the `neo4j` health check and closes the driver on shutdown. Hand the `*graph.Neo4j` to any module that needs it:

```go
res, err := g.ExecuteQuery(ctx,
    "MERGE (u:User {id: $id}) SET u.name = $name RETURN u",
    map[string]any{"id": 1, "name": "Ada"})

res, err = g.ExecuteRead(ctx, "MATCH (u:User) RETURN u.name AS name", nil)
for _, rec := range res.Records {
    name, _ := rec.Get("name")
}
```

For sessions or explicit transactions use `g.Driver()`. The compose service is Neo4j 5 Community with APOC.

## Change data capture (MySQL → Kafka → Neo4j)

`make infra` / `make up` also start:

- **debezium** — Kafka Connect with the Debezium connectors (REST on `localhost:8083`).
- **debezium-init** — runs once: creates a `debezium` MySQL user with the replication grants and registers
  the connector from [`deployments/debezium/mysql-connector.json`](deployments/debezium/mysql-connector.json). Safe to re-run with `make cdc-register`.

The connector snapshots the `app` database first, then streams the MySQL binlog (on and in `ROW` format by default in MySQL 8.4).
Every table gets its own topic, `mysql.app.<table>`, e.g. `mysql.app.users`. Messages are plain JSON
(no schema envelope), flattened to the row itself plus a few metadata fields:

```json
// key:   {"id": 1}
// value:
{"id": 1, "name": "Ada", "email": "ada@example.com", "created_at": 1734700000000,
 "__op": "c", "__table": "users", "__source_ts_ms": 1734700000123, "__deleted": "false"}
```

`__op` is `r` (snapshot read), `c` (insert), `u` (update) or `d` (delete; the row holds the last values and `__deleted` is `"true"`).
Tombstones are dropped, so every message has a value.

To sync Neo4j, consume these topics (e.g. with `messaging.NewConsumer`) and `MERGE` / `DETACH DELETE` the matching nodes
through `internal/graph`. Upsert by primary key so replays and the snapshot are harmless.

```bash
make cdc-status                                   # connector + task state
docker compose logs -f debezium                   # connect worker logs
```

Change what is captured in `mysql-connector.json` (e.g. `table.include.list`) and run `make cdc-register` to apply it.

## Health checks

- `GET /health/live` → always 200 while the process is running (use for liveness probes).
- `GET /health/ready` → runs every registered check concurrently (2s timeout each), returns 200 or 503:

```json
{
  "status": "up",
  "checks": {
    "kafka": { "status": "up", "latency_ms": 3 },
    "mysql": { "status": "up", "latency_ms": 1 },
    "redis": { "status": "up", "latency_ms": 0 }
  }
}
```

Checks also run every 15s in the background and update the `dependency_up{name="..."}` gauge, which the Grafana dashboard shows.

## Metrics

| Metric | Labels |
|---|---|
| `http_requests_total` | method, route, status |
| `http_request_duration_seconds` (histogram) | method, route |
| `http_requests_in_flight` | |
| `kafka_messages_produced_total` | topic, status |
| `kafka_messages_consumed_total` | topic, status |
| `kafka_message_handle_duration_seconds` (histogram) | topic |
| `dependency_up` | name |
| `go_sql_*` (MySQL pool stats) | db_name |
| Go runtime / process metrics | |

Routes are labelled by template (`/api/v1/users/:id`), not raw path, to keep cardinality low.

## Logging

Every log line is JSON with `@timestamp`, `level`, `message`, `service`, `env`, plus fields. Access logs include `request_id` (also returned in the `X-Request-ID` header). Logs go to daily indices `app-logs-YYYY.MM.DD`. If Elasticsearch is down at startup the app logs a warning and keeps running with stdout only.

## Adding a new module

1. Copy `internal/user` → `internal/order`, rename types.
2. Add the model to `db.AutoMigrate(...)` in `main.go` (or use a migration tool for production).
3. Build the service with whichever options it needs and add its handler to `server.Deps.Modules`.

## Adding a Kafka consumer

```go
consumers = append(consumers,
    messaging.NewConsumer(cfg.Kafka, "order.events", order.NewEventHandler(log), log),
)
```

Handlers return an error to be retried (`KAFKA_CONSUMER_MAX_RETRY`); after that the message is logged and committed. A `TODO` in `consumer.go` marks where to add a dead-letter topic.

## Notes for production

- Set `APP_ENV=production` (JSON stdout logs, gin release mode) and `MYSQL_AUTO_MIGRATE=false` with a real migration tool (golang-migrate, atlas, goose).
- Enable Elasticsearch security and set `ELASTIC_USERNAME` / `ELASTIC_PASSWORD`.
- Events are published after the DB commit, best-effort. Use the outbox pattern if you need guaranteed delivery.
- Rename the module path `github.com/your-org/go-boilerplate` (`go.mod` + imports) to your own.
