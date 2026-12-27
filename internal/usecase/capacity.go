package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"

	"zion/internal/domain"
	"zion/internal/metrics"
)

const (
	publishTimeout = 2 * time.Second
	publishLease   = 3 * time.Second // longer than publishTimeout, so a lease never ends mid-publish
	waitStep       = 20 * time.Millisecond
	requestTimeout = 6 * time.Second
)

// Limits protects MySQL in database mode.
type Limits struct {
	MaxConcurrent int           // database reservations at the same time, per running copy
	MaxWait       time.Duration // how long others wait before ErrBusy
}

type CapacityService struct {
	store  CapacityStore
	fast   FastStore // nil when Redis is disabled
	pub    Publisher
	modes  *ModeKeeper
	log    *zap.Logger
	limits Limits
	slots  chan struct{}
	merge  singleflight.Group
}

func NewCapacityService(store CapacityStore, fast FastStore, pub Publisher, modes *ModeKeeper, limits Limits, log *zap.Logger) *CapacityService {
	return &CapacityService{
		store: store, fast: fast, pub: pub, modes: modes, limits: limits,
		slots: make(chan struct{}, max(limits.MaxConcurrent, 1)),
		log:   log.Named("capacity"),
	}
}

func (s *CapacityService) Create(ctx context.Context, total uint32) (*domain.Capacity, error) {
	c := &domain.Capacity{TotalCapacity: total}
	if err := s.store.Create(ctx, c); err != nil {
		return nil, err
	}
	return c, nil // Redis loads it on the first reservation
}

// Get returns the MySQL values. In Redis mode reserved_capacity can be
// slightly behind.
func (s *CapacityService) Get(ctx context.Context, id uint64) (*domain.Capacity, error) {
	return s.store.Get(ctx, id)
}

// SetTotal may go below what is reserved; that only stops new reservations.
func (s *CapacityService) SetTotal(ctx context.Context, id uint64, total uint32) (*domain.Capacity, error) {
	return s.store.SetTotal(ctx, id, total, func(ctx context.Context, epoch uint64) error {
		if s.fast == nil {
			return domain.ErrTryAgain
		}
		if err := s.fast.SetTotal(ctx, epoch, id, total); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrTryAgain, err)
		}
		return nil
	})
}

// Reserve takes one place. Repeating it with the same request id is safe.
func (s *CapacityService) Reserve(ctx context.Context, capacityID uint64, requestID string) error {
	return s.handle(ctx, domain.Reserve, capacityID, requestID)
}

// Cancel gives the place of this request id back. Repeating it is safe.
func (s *CapacityService) Cancel(ctx context.Context, capacityID uint64, requestID string) error {
	return s.handle(ctx, domain.Cancel, capacityID, requestID)
}

// handle merges identical requests on this copy into one, so 100 repeats cost
// as much as one. Repeats on other copies are caught by Redis or MySQL.
func (s *CapacityService) handle(ctx context.Context, typ domain.TransactionType, capacityID uint64, requestID string) error {
	if !domain.ValidRequestID(requestID) {
		return domain.ErrInvalidRequestID
	}
	key := fmt.Sprintf("%s:%d:%s", typ, capacityID, requestID)
	ch := s.merge.DoChan(key, func() (any, error) {
		// Detached: one caller hanging up must not fail the others.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
		defer cancel()
		return nil, s.route(ctx, typ, capacityID, requestID)
	})
	select {
	case res := <-ch:
		return res.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *CapacityService) route(ctx context.Context, typ domain.TransactionType, capacityID uint64, requestID string) (err error) {
	st := s.modes.Current()
	defer func() {
		metrics.CapacityRequests.WithLabelValues(string(typ), string(st.Mode), resultLabel(err)).Inc()
	}()
	switch {
	case st.Mode == domain.ModeRedis && s.fast != nil:
		return s.viaRedis(ctx, typ, st.Epoch, capacityID, requestID)
	case st.Mode == domain.ModeDatabase:
		return s.viaDatabase(ctx, typ, capacityID, requestID)
	default:
		return domain.ErrTryAgain
	}
}

func (s *CapacityService) viaDatabase(ctx context.Context, typ domain.TransactionType, capacityID uint64, requestID string) error {
	timer := time.NewTimer(s.limits.MaxWait)
	defer timer.Stop()
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-timer.C:
		return domain.ErrBusy
	case <-ctx.Done():
		return ctx.Err()
	}

	write := s.store.Reserve
	if typ == domain.Cancel {
		write = s.store.Cancel
	}
	err := write(ctx, capacityID, requestID)
	if err != nil && !isAnswer(err) {
		s.log.Error("database write failed", zap.String("type", string(typ)), zap.Error(err))
		return fmt.Errorf("%w: %w", domain.ErrTryAgain, err)
	}
	return err
}

func (s *CapacityService) viaRedis(ctx context.Context, typ domain.TransactionType, epoch, capacityID uint64, requestID string) error {
	loaded := false
	deadline := time.Now().Add(publishLease + publishTimeout)
	for {
		out, err := s.fast.Decide(ctx, typ, epoch, capacityID, requestID, publishLease)
		if err != nil {
			return fmt.Errorf("%w: redis: %w", domain.ErrTryAgain, err)
		}

		switch out {
		case OutcomeOwn:
			if err := s.publish(ctx, typ, epoch, capacityID, requestID); err != nil {
				return err
			}
			return s.confirm(epoch)
		case OutcomeDone:
			return s.confirm(epoch)
		case OutcomeWait:
			if time.Now().After(deadline) {
				return domain.ErrTryAgain
			}
			select {
			case <-time.After(waitStep):
			case <-ctx.Done():
				return domain.ErrTryAgain
			}
		case OutcomeMissing:
			if loaded {
				return domain.ErrTryAgain
			}
			loaded = true
			// The row stays locked while Redis gets it, so a change of the
			// total can't slip in between.
			err := s.store.WithCapacity(ctx, capacityID, func(c domain.Capacity) error {
				return s.fast.Load(ctx, epoch, c)
			})
			if errors.Is(err, domain.ErrCapacityNotFound) {
				return err
			}
			if err != nil {
				return fmt.Errorf("%w: load capacity: %w", domain.ErrTryAgain, err)
			}
		case OutcomeFull:
			return domain.ErrCapacityFull
		case OutcomeUsed:
			return domain.ErrRequestIDUsed
		case OutcomeCancelled:
			return domain.ErrAlreadyCancelled
		case OutcomeNotFound:
			return domain.ErrReservationNotFound
		case OutcomeNotReady:
			s.modes.ReportLost(epoch)
			return domain.ErrTryAgain
		default:
			return fmt.Errorf("unknown redis outcome %q", out)
		}
	}
}

func (s *CapacityService) publish(ctx context.Context, typ domain.TransactionType, epoch, capacityID uint64, requestID string) error {
	pubCtx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	err := s.pub.PublishCapacityEvent(pubCtx, domain.CapacityEvent{
		Type: typ, CapacityID: capacityID, RequestID: requestID, Epoch: epoch, OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		// The place stays held. The next repeat of this request publishes again.
		if relErr := s.fast.Release(ctx, typ, epoch, requestID); relErr != nil {
			s.log.Warn("release lease failed", zap.Error(relErr))
		}
		return fmt.Errorf("%w: publish: %w", domain.ErrTryAgain, err)
	}
	if err := s.fast.Published(ctx, typ, epoch, requestID); err != nil {
		// Harmless: a repeat publishes again and the consumer ignores it.
		s.log.Warn("mark published failed", zap.Error(err))
	}
	return nil
}

// confirm gives a yes only while Redis is still in charge. During a switch the
// event may arrive too late to count, so the caller has to try again.
func (s *CapacityService) confirm(epoch uint64) error {
	if st := s.modes.Current(); st.Mode != domain.ModeRedis || st.Epoch != epoch {
		return domain.ErrTryAgain
	}
	return nil
}

// isAnswer reports errors that are a real answer for the caller.
func isAnswer(err error) bool {
	for _, e := range []error{
		domain.ErrCapacityNotFound, domain.ErrCapacityFull, domain.ErrReservationNotFound,
		domain.ErrAlreadyCancelled, domain.ErrRequestIDUsed, domain.ErrBusy, domain.ErrTryAgain,
	} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

func resultLabel(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, domain.ErrCapacityFull):
		return "full"
	case errors.Is(err, domain.ErrBusy):
		return "busy"
	case errors.Is(err, domain.ErrTryAgain):
		return "try_again"
	case isAnswer(err):
		return "refused"
	default:
		return "error"
	}
}
