// Package domain holds the entities, domain errors and events. It imports
// nothing from the rest of the project. The gorm/json struct tags are plain
// strings kept here on purpose, so there is one struct instead of a copy per
// layer.
package domain

import (
	"errors"
	"time"
)

var (
	ErrCapacityNotFound    = errors.New("capacity not found")
	ErrCapacityFull        = errors.New("capacity is full")
	ErrReservationNotFound = errors.New("no reservation with this request_id on this capacity")
	ErrAlreadyCancelled    = errors.New("this request_id was already cancelled")
	ErrRequestIDUsed       = errors.New("this request_id is already used on another capacity")
	ErrInvalidRequestID    = errors.New("request_id must be 1-100 visible ASCII characters without spaces")

	// ErrBusy and ErrTryAgain are safe to retry with the same request_id.
	ErrBusy     = errors.New("too many reservations right now, try again")
	ErrTryAgain = errors.New("reservations are paused for a moment, try again")
)

// Capacity is how many places exist and how many are taken.
type Capacity struct {
	ID               uint64 `gorm:"primaryKey" json:"id"`
	TotalCapacity    uint32 `gorm:"not null" json:"total_capacity"`
	ReservedCapacity uint32 `gorm:"not null;default:0" json:"reserved_capacity"`
}

type TransactionType string

const (
	Reserve TransactionType = "reserve"
	Cancel  TransactionType = "cancel"
)

// CapacityTransaction logs one reserve or one cancel. reserved_capacity is
// always the number of reserves minus the number of cancels.
//
// request_id uses a binary collation: Redis treats "a" and "A" as different
// ids, so MySQL has to as well.
type CapacityTransaction struct {
	ID         uint64          `gorm:"primaryKey"`
	CapacityID uint64          `gorm:"not null;index:idx_capacity_type,priority:1"`
	RequestID  string          `gorm:"type:varchar(100) character set ascii collate ascii_bin;not null;uniqueIndex:uq_request_type,priority:1"`
	Type       TransactionType `gorm:"type:enum('reserve','cancel');not null;uniqueIndex:uq_request_type,priority:2;index:idx_capacity_type,priority:2"`
	CreatedAt  time.Time       `gorm:"type:datetime(3);not null;default:CURRENT_TIMESTAMP(3)"`
}

// CapacityEvent goes through Kafka after Redis accepted a reserve or cancel.
type CapacityEvent struct {
	Type       TransactionType `json:"type"`
	CapacityID uint64          `json:"capacity_id"`
	RequestID  string          `json:"request_id"`
	Epoch      uint64          `json:"epoch"` // see ServiceState.Epoch
	OccurredAt time.Time       `json:"occurred_at"`
}

// Valid reports whether the consumer can store the event.
func (e CapacityEvent) Valid() bool {
	return (e.Type == Reserve || e.Type == Cancel) && e.CapacityID > 0 && ValidRequestID(e.RequestID)
}

const maxRequestIDLen = 100

// ValidRequestID allows 1-100 visible ASCII characters.
func ValidRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] <= ' ' || id[i] > '~' {
			return false
		}
	}
	return true
}
