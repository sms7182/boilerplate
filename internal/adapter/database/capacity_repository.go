package database

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"zion/internal/domain"
)

// CapacityRepository stores capacities and their transactions.
//
// Every write locks in the same order: service_state (shared), capacities
// (sorted by id), capacity_transactions. The fixed order is what prevents
// deadlocks.
type CapacityRepository struct {
	db *gorm.DB
}

func NewCapacityRepository(db *gorm.DB) *CapacityRepository {
	return &CapacityRepository{db: db}
}

func (r *CapacityRepository) Create(ctx context.Context, c *domain.Capacity) error {
	return r.db.WithContext(ctx).Create(c).Error
}

func (r *CapacityRepository) Get(ctx context.Context, id uint64) (*domain.Capacity, error) {
	var c domain.Capacity
	err := r.db.WithContext(ctx).Take(&c, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, domain.ErrCapacityNotFound
	}
	return &c, err
}

// SetTotal changes the total. In Redis mode it calls mirror while the row is
// locked, so Redis and MySQL get concurrent changes in the same order.
func (r *CapacityRepository) SetTotal(ctx context.Context, id uint64, total uint32,
	mirror func(ctx context.Context, epoch uint64) error) (*domain.Capacity, error) {
	var out *domain.Capacity
	err := r.write(ctx, func(tx *gorm.DB) error {
		st, err := lockState(tx)
		if err != nil {
			return err
		}
		if st.Mode == domain.ModeRefilling {
			return domain.ErrTryAgain
		}
		c, err := lockCapacity(tx, id)
		if err != nil {
			return err
		}
		if err := tx.Exec("UPDATE capacities SET total_capacity = ? WHERE id = ?", total, id).Error; err != nil {
			return err
		}
		c.TotalCapacity, out = total, c
		if st.Mode == domain.ModeRedis {
			return mirror(ctx, st.Epoch)
		}
		return nil
	})
	return out, err
}

// WithCapacity runs fn while the capacity row is locked.
func (r *CapacityRepository) WithCapacity(ctx context.Context, id uint64, fn func(domain.Capacity) error) error {
	return r.write(ctx, func(tx *gorm.DB) error {
		c, err := lockCapacity(tx, id)
		if err != nil {
			return err
		}
		return fn(*c)
	})
}

// Reserve takes one place directly in MySQL. It only works in database mode.
func (r *CapacityRepository) Reserve(ctx context.Context, capacityID uint64, requestID string) error {
	// Cheap answer for a repeated request, without any lock.
	if known, err := reserveResult(r.db.WithContext(ctx), capacityID, requestID); known || err != nil {
		return err
	}

	err := r.write(ctx, func(tx *gorm.DB) error {
		if err := requireDatabaseMode(tx); err != nil {
			return err
		}
		res := tx.Exec(`UPDATE capacities SET reserved_capacity = reserved_capacity + 1
			WHERE id = ? AND reserved_capacity < total_capacity`, capacityID)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			// The same request may have just taken the last place.
			if known, err := reserveResult(tx, capacityID, requestID); known || err != nil {
				return err
			}
			if err := tx.Select("id").Take(&domain.Capacity{}, capacityID).Error; errors.Is(err, gorm.ErrRecordNotFound) {
				return domain.ErrCapacityNotFound
			} else if err != nil {
				return err
			}
			return domain.ErrCapacityFull
		}
		return insertTransaction(tx, capacityID, requestID, domain.Reserve)
	})
	if errors.Is(err, gorm.ErrDuplicatedKey) { // lost the race against the same request_id
		_, err = reserveResult(r.db.WithContext(ctx), capacityID, requestID)
	}
	return err
}

// Cancel gives one place back directly in MySQL. It only works in database mode.
func (r *CapacityRepository) Cancel(ctx context.Context, capacityID uint64, requestID string) error {
	return r.write(ctx, func(tx *gorm.DB) error {
		if err := requireDatabaseMode(tx); err != nil {
			return err
		}
		if _, err := lockCapacity(tx, capacityID); err != nil {
			return err
		}
		owner, cancelled, err := findRequest(tx, requestID)
		switch {
		case err != nil:
			return err
		case owner != capacityID:
			return domain.ErrReservationNotFound
		case cancelled:
			return nil
		}
		if err := insertTransaction(tx, capacityID, requestID, domain.Cancel); err != nil {
			return err
		}
		return tx.Exec("UPDATE capacities SET reserved_capacity = reserved_capacity - 1 WHERE id = ?", capacityID).Error
	})
}

// Apply stores a batch of Kafka events and updates reserved_capacity from the
// transactions. Repeated events change nothing. It returns how many events
// were dropped because they arrived after a switch.
func (r *CapacityRepository) Apply(ctx context.Context, events []domain.CapacityEvent) (dropped int, err error) {
	err = r.write(ctx, func(tx *gorm.DB) error {
		dropped = 0
		st, err := lockState(tx)
		if err != nil {
			return err
		}

		var ids []uint64
		var rows []domain.CapacityTransaction
		for _, e := range events {
			if !st.AcceptsEvents(e.Epoch) {
				dropped++
				continue
			}
			ids = append(ids, e.CapacityID)
			rows = append(rows, domain.CapacityTransaction{CapacityID: e.CapacityID, RequestID: e.RequestID, Type: domain.Reserve})
			if e.Type == domain.Cancel {
				// A cancel implies its reserve. This keeps the sum right even
				// when the reserve event was never published.
				rows = append(rows, domain.CapacityTransaction{CapacityID: e.CapacityID, RequestID: e.RequestID, Type: domain.Cancel})
			}
		}
		if len(rows) == 0 {
			return nil
		}
		slices.Sort(ids)
		ids = slices.Compact(ids)

		var locked []uint64
		if err := tx.Raw("SELECT id FROM capacities WHERE id IN ? ORDER BY id FOR UPDATE", ids).Scan(&locked).Error; err != nil {
			return err
		}
		// IGNORE skips repeats. OnConflict can't be used: its "ON DUPLICATE KEY
		// UPDATE id=id" fails with error 1869 when new and repeated rows mix.
		if err := tx.Clauses(clause.Insert{Modifier: "IGNORE"}).Omit("CreatedAt").Create(&rows).Error; err != nil {
			return err
		}
		return tx.Exec(`UPDATE capacities c SET c.reserved_capacity = (
				SELECT COALESCE(SUM(IF(t.type = 'reserve', 1, -1)), 0)
				FROM capacity_transactions t WHERE t.capacity_id = c.id)
			WHERE c.id IN ?`, ids).Error
	})
	return dropped, err
}

// MaxTransactionID returns the highest transaction id. Every transaction up
// to it is finished: the exclusive lock waits for all writers in database mode.
func (r *CapacityRepository) MaxTransactionID(ctx context.Context) (uint64, error) {
	var id uint64
	err := r.write(ctx, func(tx *gorm.DB) error {
		var one int
		if err := tx.Raw("SELECT id FROM service_state WHERE id = 1 FOR UPDATE").Scan(&one).Error; err != nil {
			return err
		}
		return tx.Raw("SELECT COALESCE(MAX(id), 0) FROM capacity_transactions").Scan(&id).Error
	})
	return id, err
}

// Transactions returns up to limit transactions with after < id <= upTo.
func (r *CapacityRepository) Transactions(ctx context.Context, after, upTo uint64, limit int) ([]domain.CapacityTransaction, error) {
	var out []domain.CapacityTransaction
	err := r.db.WithContext(ctx).Where("id > ? AND id <= ?", after, upTo).Order("id").Limit(limit).Find(&out).Error
	return out, err
}

// Capacities returns up to limit capacities with id > after.
func (r *CapacityRepository) Capacities(ctx context.Context, after uint64, limit int) ([]domain.Capacity, error) {
	var out []domain.Capacity
	err := r.db.WithContext(ctx).Where("id > ?", after).Order("id").Limit(limit).Find(&out).Error
	return out, err
}

// write runs fn in a READ COMMITTED transaction and repeats it when MySQL
// picked it as a deadlock victim.
func (r *CapacityRepository) write(ctx context.Context, fn func(tx *gorm.DB) error) error {
	const attempts = 3
	for attempt := 1; ; attempt++ {
		err := r.db.WithContext(ctx).Transaction(fn, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		var me *mysqldriver.MySQLError
		if !errors.As(err, &me) || me.Number != 1213 || attempt == attempts {
			return err
		}
		time.Sleep(time.Duration(attempt) * 5 * time.Millisecond)
	}
}

func lockState(tx *gorm.DB) (domain.ServiceState, error) {
	var st domain.ServiceState
	err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Take(&st, 1).Error
	return st, err
}

func requireDatabaseMode(tx *gorm.DB) error {
	st, err := lockState(tx)
	if err == nil && st.Mode != domain.ModeDatabase {
		return domain.ErrTryAgain
	}
	return err
}

func lockCapacity(tx *gorm.DB, id uint64) (*domain.Capacity, error) {
	var c domain.Capacity
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Take(&c, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, domain.ErrCapacityNotFound
	}
	return &c, err
}

func insertTransaction(tx *gorm.DB, capacityID uint64, requestID string, typ domain.TransactionType) error {
	return tx.Omit("CreatedAt").Create(&domain.CapacityTransaction{CapacityID: capacityID, RequestID: requestID, Type: typ}).Error
}

// findRequest returns the capacity a request id belongs to (0 = unknown).
func findRequest(tx *gorm.DB, requestID string) (owner uint64, cancelled bool, err error) {
	var rows []domain.CapacityTransaction
	if err := tx.Where("request_id = ?", requestID).Find(&rows).Error; err != nil {
		return 0, false, err
	}
	for _, t := range rows {
		owner = t.CapacityID
		cancelled = cancelled || t.Type == domain.Cancel
	}
	return owner, cancelled, nil
}

// reserveResult returns the earlier result of this request id, if there is one.
func reserveResult(tx *gorm.DB, capacityID uint64, requestID string) (known bool, err error) {
	owner, cancelled, err := findRequest(tx, requestID)
	switch {
	case err != nil:
		return false, err
	case owner == 0:
		return false, nil
	case owner != capacityID:
		return true, domain.ErrRequestIDUsed
	case cancelled:
		return true, domain.ErrAlreadyCancelled
	default:
		return true, nil
	}
}
