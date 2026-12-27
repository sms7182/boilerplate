# Go Boilerplate

Production-style starter for a Go API service:

| Concern            | Library / tool                                  |
|--------------------|-------------------------------------------------|
| HTTP API           | [gin](https://github.com/gin-gonic/gin)         |
| gRPC API           | [grpc-go](https://github.com/grpc/grpc-go) + [buf](https://buf.build) for code generation — **optional** |
| ORM / DB           | [GORM](https://gorm.io) + MySQL 8               |
| Cache              | [go-redis v9](https://github.com/redis/go-redis) — **optional** |
| Messaging          | [kafka-go](https://github.com/segmentio/kafka-go) producer + consumer group — **optional** |
| Logging            | [zap](https://github.com/uber-go/zap) → stdout + Elasticsearch (view in Kibana / Grafana) |
| Metrics            | Prometheus client → Prometheus → Grafana (dashboard pre-provisioned) |
| Health checks      | `/health/live`, `/health/ready` (MySQL, Redis, Kafka) |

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
| localhost:50051                       | gRPC API (plaintext)                  |
| http://localhost:8080/health/ready    | Readiness (dependency checks)         |
| http://localhost:8080/metrics         | Prometheus metrics                    |
| http://localhost:3000                 | Grafana (admin / admin) → *Go Boilerplate* folder |
| http://localhost:9090                 | Prometheus                            |
| http://localhost:5601                 | Kibana — create data view `app-logs-*`, time field `@timestamp` |
| http://localhost:8090                 | Kafka UI                              |

Try it:

```bash
curl -X POST localhost:8080/api/v1/users -H 'Content-Type: application/json' \
     -d '{"name":"Ada","email":"ada@example.com"}'
curl localhost:8080/api/v1/users/1      # 2nd call is served from Redis
curl localhost:8080/health/ready
```

Creating a user publishes a `user.created` event to `user.events`; the consumer in the same process logs it.

## gRPC

New services can call this project over gRPC, while existing clients keep using the HTTP API. Both run in the same process and call the same `user.Service`, so business logic and validation rules live in one place:

```
HTTP  :8080   user.Handler      ─┐
                                 ├─> user.Service -> repository / cache / events
gRPC  :50051  user.GRPCHandler  ─┘
```

| gRPC | HTTP |
|---|---|
| `user.v1.UserService/CreateUser` | `POST /api/v1/users` |
| `user.v1.UserService/GetUser` | `GET /api/v1/users/:id` |
| `user.v1.UserService/ListUsers` | `GET /api/v1/users` |
| `grpc.health.v1.Health/Check` | `GET /health/live` |
| `grpc.health.v1.Health/Check` with service `ready` | `GET /health/ready` |

Try it with [grpcurl](https://github.com/fullstorydev/grpcurl):

```bash
grpcurl -plaintext localhost:50051 list
grpcurl -plaintext -d '{"name":"Ada","email":"ada@example.com"}' localhost:50051 user.v1.UserService/CreateUser
grpcurl -plaintext -d '{"id":1}' localhost:50051 user.v1.UserService/GetUser
```

Call it from another Go service by importing the generated client:

```go
import userv1 "github.com/your-org/go-boilerplate/api/gen/user/v1"

conn, err := grpc.NewClient("app:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
if err != nil { ... }
defer conn.Close()

ctx, cancel := context.WithTimeout(ctx, 3*time.Second) // always set a deadline
defer cancel()
res, err := userv1.NewUserServiceClient(conn).GetUser(ctx, &userv1.GetUserRequest{Id: 1})
if status.Code(err) == codes.NotFound { ... }
```

Services in other languages generate their client from `api/proto`.

To change the API, edit the `.proto` file, run `make proto` and commit `api/gen` too. Handlers return a gRPC status for errors the caller should see; any other error is logged and sent as `INTERNAL` without details.

## Turning Redis / Kafka on and off

Both are controlled by env vars, and **`cmd/api/main.go` only wires what is enabled**:

```env
REDIS_ENABLED=false           # no Redis client, no cache, no redis health check
KAFKA_ENABLED=false           # no producer, no consumer, no kafka health check
KAFKA_CONSUMER_ENABLED=false  # keep the producer, don't run consumers
ELASTIC_ENABLED=false         # stdout logs only
GRPC_ENABLED=false            # HTTP only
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
api/
  proto/                        .proto files (the gRPC contract)
  gen/                          generated Go code, importable by other services (`make proto`)
internal/
  config/                       env/.env loading + validation
  logger/                       zap + async Elasticsearch bulk writer
  database/                     GORM MySQL connection (retry, pool, zap-backed GORM logs)
  cache/                        Redis wrapper
  messaging/                    Kafka producer, consumer (retry + metrics), topic creation, health ping
  metrics/                      Prometheus metric definitions
  health/                       health-check registry + /live /ready handlers
  grpcserver/                   gRPC server, health, interceptor (request-id, access log, metrics, panic recovery)
  server/                       gin router
  server/middleware/            request-id, access log, metrics, panic recovery
  user/                         example module: model → repository → service → HTTP + gRPC handlers (+ Kafka event handler)
deployments/
  prometheus/prometheus.yml
  grafana/provisioning/         Prometheus + Elasticsearch datasources, dashboard provider
  grafana/dashboards/           Service overview dashboard
docker-compose.yml              MySQL, Redis, Kafka (KRaft), Kafka UI, ES, Kibana, Prometheus, Grafana, app
```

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
| `grpc_requests_total` | method, code |
| `grpc_request_duration_seconds` (histogram) | method |
| `grpc_requests_in_flight` | |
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
4. For gRPC, add `api/proto/order/v1/order.proto`, run `make proto`, and add the gRPC handler to `grpcserver.Deps.Modules`.

## Adding a Kafka consumer

```go
consumers = append(consumers,
    messaging.NewConsumer(cfg.Kafka, "order.events", order.NewEventHandler(log), log),
)
```

Handlers return an error to be retried (`KAFKA_CONSUMER_MAX_RETRY`); after that the message is logged and committed. A `TODO` in `consumer.go` marks where to add a dead-letter topic.

## Notes for production

- The gRPC port has no TLS or authentication (nor does the HTTP API). Keep it on a private network, or add TLS/mTLS and an auth interceptor in `internal/grpcserver`.
- Set `APP_ENV=production` (JSON stdout logs, gin release mode) and `MYSQL_AUTO_MIGRATE=false` with a real migration tool (golang-migrate, atlas, goose).
- Enable Elasticsearch security and set `ELASTIC_USERNAME` / `ELASTIC_PASSWORD`.
- Events are published after the DB commit, best-effort. Use the outbox pattern if you need guaranteed delivery.
- Rename the module path `github.com/your-org/go-boilerplate` (`go.mod` + imports) to your own.
