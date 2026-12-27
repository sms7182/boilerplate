// Package usecase holds the application logic. It depends only on domain and
// on the small interfaces below, which the adapters implement.
package usecase

import (
	"context"
	"time"

	"zion/internal/domain"
)

// CapacityStore is MySQL.
type CapacityStore interface {
	Create(ctx context.Context, c *domain.Capacity) error
	Get(ctx context.Context, id uint64) (*domain.Capacity, error)
	SetTotal(ctx context.Context, id uint64, total uint32, mirror func(ctx context.Context, epoch uint64) error) (*domain.Capacity, error)
	WithCapacity(ctx context.Context, id uint64, fn func(domain.Capacity) error) error
	Reserve(ctx context.Context, capacityID uint64, requestID string) error
	Cancel(ctx context.Context, capacityID uint64, requestID string) error

	MaxTransactionID(ctx context.Context) (uint64, error)
	Transactions(ctx context.Context, after, upTo uint64, limit int) ([]domain.CapacityTransaction, error)
	Capacities(ctx context.Context, after uint64, limit int) ([]domain.Capacity, error)
}

// StateStore is the shared service_state row.
type StateStore interface {
	Load(ctx context.Context) (domain.ServiceState, error)
	Change(ctx context.Context, from, next domain.ServiceState) (bool, error)
	Age(ctx context.Context) (time.Duration, error)
	Lead(ctx context.Context, fn func(ctx context.Context) error) error
}

// Outcome is what the Redis script decided.
type Outcome string

const (
	OutcomeOwn       Outcome = "own"       // accepted, and this caller must publish the event
	OutcomeDone      Outcome = "done"      // accepted earlier, event already published
	OutcomeWait      Outcome = "wait"      // accepted earlier, another caller is publishing it
	OutcomeFull      Outcome = "full"      // no free place
	OutcomeUsed      Outcome = "used"      // request id belongs to another capacity
	OutcomeCancelled Outcome = "cancelled" // request id was reserved and cancelled before
	OutcomeNotFound  Outcome = "notfound"  // nothing to cancel
	OutcomeMissing   Outcome = "missing"   // capacity is not in Redis yet
	OutcomeNotReady  Outcome = "notready"  // Redis has lost its data
)

// FastStore is Redis.
type FastStore interface {
	// Decide checks and applies a reserve or cancel in one atomic step. On
	// OutcomeOwn the caller has lease time to publish the event.
	Decide(ctx context.Context, typ domain.TransactionType, epoch, capacityID uint64, requestID string, lease time.Duration) (Outcome, error)
	// Published ends the lease: repeats now get OutcomeDone.
	Published(ctx context.Context, typ domain.TransactionType, epoch uint64, requestID string) error
	// Release gives the lease up, so the next repeat publishes the event.
	Release(ctx context.Context, typ domain.TransactionType, epoch uint64, requestID string) error
	// Load adds a capacity unless it is already there.
	Load(ctx context.Context, epoch uint64, c domain.Capacity) error
	SetTotal(ctx context.Context, epoch, capacityID uint64, total uint32) error

	RunID(ctx context.Context) (string, error)
	// Expect refuses new connections to any other Redis process.
	Expect(runID string)
	FillRequests(ctx context.Context, epoch uint64, txs []domain.CapacityTransaction) error
	FillCapacities(ctx context.Context, epoch uint64, cs []domain.Capacity) error
	MarkReady(ctx context.Context, epoch uint64) error
	// Cleanup deletes the keys of epochs before keep.
	Cleanup(ctx context.Context, keep uint64) error
}

// Publisher sends an event and returns once Kafka has stored it.
type Publisher interface {
	PublishCapacityEvent(ctx context.Context, e domain.CapacityEvent) error
}

// EventLog tells how far the consumer is.
type EventLog interface {
	// End returns the current end of every partition.
	End(ctx context.Context) (map[int]int64, error)
	// Reached reports whether the consumer has handled everything before end.
	Reached(ctx context.Context, end map[int]int64) (bool, error)
}
