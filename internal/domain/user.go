// Package domain holds the entities, domain errors and events. It imports
// nothing from the rest of the project. The gorm/json struct tags are plain
// strings kept here on purpose, so there is one User struct instead of a copy
// per layer.
package domain

import (
	"errors"
	"time"
)

var (
	ErrUserNotFound = errors.New("user not found")
	ErrEmailTaken   = errors.New("email already in use")
)

type User struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	Name      string    `gorm:"size:100;not null" json:"name"`
	Email     string    `gorm:"size:255;not null;uniqueIndex" json:"email"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// UserEvent is what gets published to Kafka.
type UserEvent struct {
	Type       string    `json:"type"` // e.g. user.created
	User       User      `json:"user"`
	OccurredAt time.Time `json:"occurred_at"`
}

const EventUserCreated = "user.created"
