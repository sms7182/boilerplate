# Zion capacity service: build plan

Design (approved by Ali, 2026-12-27): https://claude.ai/artifact/EncA8U2WQup4wwruSkcXdH

## Rules every step keeps

- A capacity has only `id`, `total_capacity`, `reserved_capacity`. One request takes one place.
- A caller always gets a direct answer: done, refused, or "try again" (429/503).
- A yes in Redis mode is given only after Kafka accepted the event.
- A request id belongs to one capacity. Repeats return the first result.
- Lock order in MySQL is always `service_state`, then `capacities` (sorted by id), then `capacity_transactions`.

## Mode switch

`service_state` has one row: `mode`, `epoch`, `redis_run_id`, `changed_at`.

| Mode | Who decides | Leaves when |
|---|---|---|
| `redis` | Redis script | Redis fails 3 checks in a row, lost its data, or restarted |
| `draining` | nobody (503) | 2 s have passed and the consumer handled every event Kafka had by then |
| `database` | MySQL | Redis was healthy for 10 checks in a row |
| `refilling` | nobody (503) | Redis holds a full copy again (or back to `database` if that fails) |

- Every copy re-reads the row each 500 ms and stops trusting its view after 1.5 s. This is why 2 s of draining is enough.
- Database reservations hold a shared lock on the row, so `refilling` starts only after they finish.
- Redis keys carry the epoch. A refill writes a new epoch, so old keys can never be read again.
- Events carry the epoch. The consumer drops events that arrive after draining ended: no caller got a yes for them.
- Most of the refill runs while the database still serves requests; only the last part needs the pause.

## Steps

1. Rename the module to `zion`, remove the user example, Redis no longer needed at startup or for readiness.
2. `domain`, `adapter/database`: tables, reserve, cancel, apply events, state row.
3. `adapter/cache`: Lua scripts, refill.
4. `adapter/messaging`: batch consumer that never skips a valid event, drained check.
5. `usecase`: service (routing, merge of identical requests, limit) and mode keeper (switching).
6. HTTP and gRPC handlers, `internal/app` wiring.
7. `internal/e2e`: tests against real MySQL, Redis and Kafka, including cut connections and several copies.
