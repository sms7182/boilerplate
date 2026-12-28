# Zion

Zion answers one question quickly: does this capacity still have a free place?

- **Redis** decides, in one atomic script.
- **Kafka** carries every reserve and cancel to our own consumer.
- **MySQL** keeps the transactions and `reserved_capacity`. When Redis is down, MySQL decides.

A caller always gets a direct answer: reserved, full, or "try again".

## Quick start

```bash
cp .env.example .env
make infra     # MySQL, Redis, Kafka, plus Elasticsearch, Kibana, Prometheus, Grafana
make run
```

Zion itself only needs MySQL, Redis and Kafka. To skip the rest, run `docker compose up -d mysql redis kafka` and set `ELASTIC_ENABLED=false`.

```bash
curl -X POST localhost:8080/api/v1/capacities -H 'Content-Type: application/json' -d '{"total_capacity":100}'
curl -X POST localhost:8080/api/v1/capacities/1/reserve -H 'Content-Type: application/json' -d '{"request_id":"order-1"}'
curl -X POST localhost:8080/api/v1/capacities/1/cancel -H 'Content-Type: application/json' -d '{"request_id":"order-1"}'
curl localhost:8080/api/v1/capacities/1
```

## API

gRPC has the same actions on port 50051 (`api/proto/capacity/v1/capacity.proto`).

| Action | HTTP | gRPC |
|---|---|---|
| Create | `POST /api/v1/capacities` `{"total_capacity"}` | `CreateCapacity` |
| Read | `GET /api/v1/capacities/:id` | `GetCapacity` |
| Change the total | `PATCH /api/v1/capacities/:id` `{"total_capacity"}` | `UpdateCapacity` |
| Reserve one place | `POST /api/v1/capacities/:id/reserve` `{"request_id"}` | `ReserveCapacity` |
| Cancel | `POST /api/v1/capacities/:id/cancel` `{"request_id"}` | `CancelReservation` |

| Answer | HTTP | `code` | gRPC |
|---|---|---|---|
| Done (also for a repeat) | 200 | | `OK` |
| No free place | 409 | `full` | `FAILED_PRECONDITION` |
| Request id was cancelled before | 409 | `already_cancelled` | `FAILED_PRECONDITION` |
| Request id belongs to another capacity | 409 | `request_id_used` | `ALREADY_EXISTS` |
| No such capacity / reservation | 404 | `capacity_not_found` / `reservation_not_found` | `NOT_FOUND` |
| Too many requests while MySQL decides | 429 | `try_again` | `RESOURCE_EXHAUSTED` |
| Paused for a moment | 503 | `try_again` | `UNAVAILABLE` |

On `try_again`, a timeout or a lost connection, **repeat with the same `request_id`**. It can never take a second place. `reserved_capacity` in a read comes from MySQL and can be slightly behind Redis.

## How a reservation works

**Redis up:** the script checks the request id and the free place and takes it. Zion publishes the event and answers once Kafka has stored it. The consumer saves events in batches and sets `reserved_capacity` to reserves minus cancels.

**Redis down:** one short MySQL transaction does the same. 20 run at a time per copy (`CAPACITY_DB_MAX_CONCURRENT`), others wait up to 500 ms (`CAPACITY_DB_MAX_WAIT`) and then get 429.

**Same request id many times:** repeats on one copy share one call. Repeats on other copies are caught by the Redis script or by the unique key on `request_id` + `type`.

## Switching between Redis and MySQL

The row in `service_state` tells every copy who decides.

| Mode | Who decides | Next |
|---|---|---|
| `redis` | Redis | `draining` after 3 failed checks, a Redis restart, or lost data |
| `draining` | nobody, callers get 503 | `database` once MySQL has every event from Kafka |
| `database` | MySQL | `refilling` after Redis was healthy for about 5 seconds |
| `refilling` | nobody, callers get 503 | `redis` once Redis has a full copy |

The pause while draining is there because MySQL can be behind Redis. Reserving too early could sell a place twice. The details are in `internal/usecase/mode.go`.

## What happens when something is down

| Down | Reservations | After it is back |
|---|---|---|
| Redis | Short pause, then MySQL decides | Redis is refilled and decides again |
| MySQL | Continue through Redis and Kafka. New capacities, reads and capacities not yet used since the last refill fail | The consumer catches up |
| Kafka | 503 while Redis decides, because the event can't be saved safely. They work while MySQL decides | Continue |

`/health/ready` only depends on MySQL. Redis and Kafka are reported there but don't make Zion unready.

## Limits to know

- Use a single Redis (replicas are fine), not Redis Cluster. It needs `maxmemory-policy noeviction`.
- Request ids stay in Redis and MySQL, so both grow with the number of reservations. There is no cleanup yet.
- A caller that gets "try again" and never repeats can leave one place held in Redis until the next refill.
- At least one running copy needs `KAFKA_CONSUMER_ENABLED=true`.
- If one copy alone can't reach Redis, all copies switch to MySQL.
- HTTP and gRPC have no login and no TLS. Keep them on a private network.
- For production, set `MYSQL_AUTO_MIGRATE=false` and use a migration tool.

## Code

```
adapter ──> usecase ──> domain
```

```
cmd/api/main.go        config, servers, shutdown
internal/
  app/                 connects MySQL, Redis, Kafka and the service
  domain/              capacity, transaction, event, state
  usecase/             capacity.go (reserve and cancel), mode.go (switching)
  adapter/cache/       Redis scripts and refill
  adapter/database/    MySQL queries
  adapter/messaging/   Kafka producer, batch consumer, consumer position
  adapter/httpapi/     HTTP
  adapter/grpcapi/     gRPC
  e2e/                 tests against real MySQL, Redis and Kafka
```

`make test` runs everything. The tests in `internal/e2e` need `make infra`; they use their own database, topic and keys, and are skipped when the servers are not running. After changing a `.proto` file, run `make proto`.

## Metrics

| Metric | Labels |
|---|---|
| `http_requests_total` | method, route, status |
| `http_request_duration_seconds` (histogram) | method, route |
| `http_requests_in_flight` | |
| `grpc_requests_total` | method, code |
| `grpc_request_duration_seconds` (histogram) | method |
| `grpc_requests_in_flight` | |
| `capacity_requests_total` | type, mode, result |
| `capacity_mode` | mode (1 = active) |
| `kafka_messages_produced_total` | topic, status |
| `kafka_messages_consumed_total` | topic, status |
| `kafka_message_handle_duration_seconds` (histogram) | topic |
| `dependency_up` | name |
| `go_sql_*` (MySQL pool stats) | db_name |
| Go runtime / process metrics | |

Routes are labelled by template (`/api/v1/capacities/:id`), not raw path, to keep cardinality low.

## Logging

Every log line is JSON with `@timestamp`, `level`, `message`, `service`, `env`, plus fields. Access logs include `request_id` (also returned in the `X-Request-ID` header). Logs go to daily indices `app-logs-YYYY.MM.DD`. If Elasticsearch is down at startup the app logs a warning and keeps running with stdout only.
