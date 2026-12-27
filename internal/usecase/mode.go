package usecase

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"zion/internal/domain"
	"zion/internal/metrics"
)

// ModeTiming holds the switch timings. Grace must be longer than MaxAge: after
// Grace no copy can still trust a view from before the switch.
type ModeTiming struct {
	Interval    time.Duration // how often a copy reads the state and checks Redis
	CallTimeout time.Duration // limit for one state read or Redis check
	MaxAge      time.Duration // a view older than this is not trusted
	Grace       time.Duration // minimum time in draining
	FailAfter   int           // failed Redis checks in a row before leaving Redis
	StableAfter int           // good Redis checks in a row before going back
	SwitchLimit time.Duration // one drain or refill attempt; it is repeated if it fails
}

func DefaultModeTiming() ModeTiming {
	return ModeTiming{
		Interval:    500 * time.Millisecond,
		CallTimeout: 500 * time.Millisecond,
		MaxAge:      1500 * time.Millisecond,
		Grace:       2 * time.Second,
		FailAfter:   3,
		StableAfter: 10,
		SwitchLimit: 5 * time.Minute,
	}
}

const fillPage = 2000

var errRedisDisabled = errors.New("redis is disabled")

// ModeKeeper knows who decides right now, Redis or MySQL, and performs the
// switch between them. Every running copy has one; a MySQL lock makes sure
// only one of them switches at a time.
type ModeKeeper struct {
	state  StateStore
	store  CapacityStore
	fast   FastStore // nil when Redis is disabled
	events EventLog
	log    *zap.Logger
	timing ModeTiming

	loadMu sync.Mutex // one refresh at a time, so views never go backwards
	mu     sync.RWMutex
	view   domain.ServiceState
	seenAt time.Time

	lostEpoch atomic.Uint64
	failed    int
	healthy   int
}

func NewModeKeeper(state StateStore, store CapacityStore, fast FastStore, events EventLog, timing ModeTiming, log *zap.Logger) *ModeKeeper {
	return &ModeKeeper{state: state, store: store, fast: fast, events: events, timing: timing, log: log.Named("mode")}
}

// Current returns the state, or an empty mode when the view is too old.
func (k *ModeKeeper) Current() domain.ServiceState {
	k.mu.RLock()
	defer k.mu.RUnlock()
	if time.Since(k.seenAt) > k.timing.MaxAge {
		return domain.ServiceState{}
	}
	return k.view
}

// ReportLost says that Redis has no data for this epoch.
func (k *ModeKeeper) ReportLost(epoch uint64) { k.lostEpoch.Store(epoch) }

// Run blocks until ctx is cancelled.
func (k *ModeKeeper) Run(ctx context.Context) {
	k.Refresh(ctx)
	var wg sync.WaitGroup
	for _, step := range []func(context.Context){k.Refresh, k.check} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(k.timing.Interval)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					step(ctx)
				}
			}
		}()
	}
	wg.Wait()
}

// Refresh reads the shared state.
func (k *ModeKeeper) Refresh(ctx context.Context) {
	k.loadMu.Lock()
	defer k.loadMu.Unlock()

	start := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, k.timing.CallTimeout)
	defer cancel()
	st, err := k.state.Load(callCtx)

	k.mu.Lock()
	// When MySQL is down nobody can switch, so the last view stays valid and
	// reservations continue through Redis and Kafka.
	k.seenAt = start
	if err == nil {
		k.view = st
	}
	st = k.view
	k.mu.Unlock()

	if err != nil {
		if ctx.Err() == nil {
			k.log.Warn("state read failed", zap.Error(err))
		}
		return
	}
	if k.fast != nil {
		k.fast.Expect(st.RedisRunID)
	}
	for _, m := range domain.Modes {
		v := 0.0
		if m == st.Mode {
			v = 1
		}
		metrics.CapacityMode.WithLabelValues(string(m)).Set(v)
	}
}

// check looks at Redis and moves the switch one step when needed.
func (k *ModeKeeper) check(ctx context.Context) {
	runID, err := k.redisRunID(ctx)
	if err != nil {
		k.failed, k.healthy = k.failed+1, 0
	} else {
		k.failed, k.healthy = 0, k.healthy+1
	}

	st := k.Current()
	switch st.Mode {
	case domain.ModeRedis:
		var reason string
		switch {
		case k.failed >= k.timing.FailAfter:
			reason = "redis is down: " + err.Error()
		case err == nil && runID != st.RedisRunID:
			reason = "redis restarted"
		case k.lostEpoch.Load() == st.Epoch:
			reason = "redis lost its data"
		default:
			return
		}
		next := st
		next.Mode = domain.ModeDraining
		k.change(ctx, st, next, reason)
	case domain.ModeDraining:
		k.lead(ctx, st, k.drain)
	case domain.ModeDatabase:
		if k.healthy >= k.timing.StableAfter {
			k.lead(ctx, st, k.refill)
		}
	case domain.ModeRefilling:
		// Only reached with the lock when the copy that was refilling died.
		k.lead(ctx, st, func(ctx context.Context, st domain.ServiceState) error {
			return k.backToDatabase(ctx, st, "refill was interrupted")
		})
	}
}

func (k *ModeKeeper) redisRunID(ctx context.Context) (string, error) {
	if k.fast == nil {
		return "", errRedisDisabled
	}
	ctx, cancel := context.WithTimeout(ctx, k.timing.CallTimeout)
	defer cancel()
	return k.fast.RunID(ctx)
}

// lead runs step if no other copy is switching and the state is still seen.
func (k *ModeKeeper) lead(ctx context.Context, seen domain.ServiceState, step func(context.Context, domain.ServiceState) error) {
	ctx, cancel := context.WithTimeout(ctx, k.timing.SwitchLimit)
	defer cancel()
	err := k.state.Lead(ctx, func(ctx context.Context) error {
		st, err := k.state.Load(ctx)
		if err != nil || st.Mode != seen.Mode || st.Epoch != seen.Epoch {
			return err
		}
		return step(ctx, st)
	})
	if err != nil && ctx.Err() == nil {
		k.log.Warn("switch step failed, will repeat", zap.String("mode", string(seen.Mode)), zap.Error(err))
	}
}

// drain waits until MySQL has every reservation that was confirmed by Redis,
// then lets MySQL decide.
func (k *ModeKeeper) drain(ctx context.Context, st domain.ServiceState) error {
	age, err := k.state.Age(ctx)
	if err != nil {
		return err
	}
	if err := sleep(ctx, k.timing.Grace-age); err != nil {
		return err
	}
	end, err := k.events.End(ctx)
	if err != nil {
		return fmt.Errorf("read kafka end: %w", err)
	}
	for {
		done, err := k.events.Reached(ctx, end)
		if err != nil {
			return fmt.Errorf("read consumer position: %w", err)
		}
		if done {
			break
		}
		if err := sleep(ctx, 50*time.Millisecond); err != nil {
			return err
		}
	}
	next := st
	next.Mode = domain.ModeDatabase
	return k.change(ctx, st, next, "consumer has caught up")
}

// refill copies MySQL into a new Redis epoch, then lets Redis decide. The long
// part runs while MySQL still serves requests; only the rows added meanwhile
// and the counters are copied during the pause.
func (k *ModeKeeper) refill(ctx context.Context, st domain.ServiceState) (err error) {
	runID, err := k.fast.RunID(ctx)
	if err != nil {
		return err
	}
	next := domain.ServiceState{ID: st.ID, Mode: domain.ModeRefilling, Epoch: st.Epoch + 1}

	copied, err := k.store.MaxTransactionID(ctx)
	if err != nil {
		return err
	}
	if err := k.copyRequests(ctx, next.Epoch, 0, copied); err != nil {
		return err
	}

	if err := k.change(ctx, st, next, "redis is stable"); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, k.backToDatabase(context.WithoutCancel(ctx), next, "refill failed"))
		}
	}()

	last, err := k.store.MaxTransactionID(ctx)
	if err != nil {
		return err
	}
	if err := k.copyRequests(ctx, next.Epoch, copied, last); err != nil {
		return err
	}
	if err := k.copyCapacities(ctx, next.Epoch); err != nil {
		return err
	}
	if err := k.fast.MarkReady(ctx, next.Epoch); err != nil {
		return err
	}
	if now, err := k.fast.RunID(ctx); err != nil || now != runID {
		return fmt.Errorf("redis restarted during the refill (%v)", err)
	}

	done := next
	done.Mode, done.RedisRunID = domain.ModeRedis, runID
	if err := k.change(ctx, next, done, "redis is filled"); err != nil {
		return err
	}
	if err := k.fast.Cleanup(ctx, done.Epoch); err != nil {
		k.log.Warn("cleanup of old redis keys failed", zap.Error(err))
	}
	return nil
}

func (k *ModeKeeper) copyRequests(ctx context.Context, epoch, after, upTo uint64) error {
	for {
		page, err := k.store.Transactions(ctx, after, upTo, fillPage)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return nil
		}
		if err := k.fast.FillRequests(ctx, epoch, page); err != nil {
			return err
		}
		after = page[len(page)-1].ID
	}
}

func (k *ModeKeeper) copyCapacities(ctx context.Context, epoch uint64) error {
	var after uint64
	for {
		page, err := k.store.Capacities(ctx, after, fillPage)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return nil
		}
		if err := k.fast.FillCapacities(ctx, epoch, page); err != nil {
			return err
		}
		after = page[len(page)-1].ID
	}
}

func (k *ModeKeeper) backToDatabase(ctx context.Context, st domain.ServiceState, reason string) error {
	next := st
	next.Mode = domain.ModeDatabase
	k.healthy = 0
	return k.change(ctx, st, next, reason)
}

func (k *ModeKeeper) change(ctx context.Context, from, next domain.ServiceState, reason string) error {
	ok, err := k.state.Change(ctx, from, next)
	if err != nil {
		k.log.Error("mode change failed", zap.String("to", string(next.Mode)), zap.Error(err))
		return err
	}
	k.Refresh(ctx)
	if !ok {
		return fmt.Errorf("another copy already left %s", from.Mode)
	}
	k.log.Info("mode changed", zap.String("from", string(from.Mode)), zap.String("to", string(next.Mode)),
		zap.Uint64("epoch", next.Epoch), zap.String("reason", reason))
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
