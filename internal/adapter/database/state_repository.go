package database

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"zion/internal/domain"
)

// StateRepository reads and changes the one service_state row.
type StateRepository struct {
	db *gorm.DB
}

func NewStateRepository(db *gorm.DB) *StateRepository { return &StateRepository{db: db} }

// Init creates the row on the first start. MySQL decides until Redis is filled.
func (r *StateRepository) Init(ctx context.Context) error {
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).
		Create(&domain.ServiceState{ID: 1, Mode: domain.ModeDatabase, Epoch: 1, ChangedAt: time.Now().UTC()}).Error
}

func (r *StateRepository) Load(ctx context.Context) (domain.ServiceState, error) {
	var st domain.ServiceState
	err := r.db.WithContext(ctx).Take(&st, 1).Error
	return st, err
}

// Change moves from to next, and reports false when another copy was faster.
func (r *StateRepository) Change(ctx context.Context, from, next domain.ServiceState) (bool, error) {
	res := r.db.WithContext(ctx).Exec(`UPDATE service_state
		SET mode = ?, epoch = ?, redis_run_id = ?, changed_at = UTC_TIMESTAMP(3)
		WHERE id = 1 AND mode = ? AND epoch = ?`,
		next.Mode, next.Epoch, next.RedisRunID, from.Mode, from.Epoch)
	return res.RowsAffected == 1, res.Error
}

// Age is the time since the last change, by MySQL's own clock.
func (r *StateRepository) Age(ctx context.Context) (time.Duration, error) {
	var us int64
	err := r.db.WithContext(ctx).
		Raw("SELECT TIMESTAMPDIFF(MICROSECOND, changed_at, UTC_TIMESTAMP(3)) FROM service_state WHERE id = 1").
		Scan(&us).Error
	return time.Duration(us) * time.Microsecond, err
}

// Lead runs fn if no other copy is running a switch right now.
func (r *StateRepository) Lead(ctx context.Context, fn func(ctx context.Context) error) error {
	_, err := withLock(ctx, r.db, "switch", 0, fn)
	return err
}

// Migrate creates or updates the tables. Copies that start at the same time
// take turns, because two of them can't create the same table.
func Migrate(ctx context.Context, db *gorm.DB) error {
	got, err := withLock(ctx, db, "migrate", time.Minute, func(ctx context.Context) error {
		return db.WithContext(ctx).AutoMigrate(&domain.Capacity{}, &domain.CapacityTransaction{}, &domain.ServiceState{})
	})
	if err == nil && !got {
		return errors.New("another copy is still migrating")
	}
	return err
}

// withLock runs fn while holding a MySQL lock, and reports false when it did
// not get the lock within wait.
func withLock(ctx context.Context, db *gorm.DB, name string, wait time.Duration, fn func(ctx context.Context) error) (bool, error) {
	sqlDB, err := db.DB()
	if err != nil {
		return false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()

	// The lock name includes the database, because MySQL locks are server-wide.
	var got sql.NullInt64
	err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(CONCAT('zion:', ?, ':', DATABASE()), ?)", name, int(wait.Seconds())).Scan(&got)
	if err != nil || got.Int64 != 1 {
		return false, err
	}
	defer func() {
		// Also release when ctx is already cancelled; the connection is reused.
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(c, "DO RELEASE_LOCK(CONCAT('zion:', ?, ':', DATABASE()))", name)
	}()
	return true, fn(ctx)
}
