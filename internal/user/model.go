// Package user is an example feature module showing the full flow:
// gin handler -> service (Redis cache + Kafka events, both optional) -> GORM repository.
// Copy this folder as a template for new modules.
package user

import "time"

type User struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	Name      string    `gorm:"size:100;not null" json:"name"`
	Email     string    `gorm:"size:255;not null;uniqueIndex" json:"email"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateUserRequest struct {
	Name  string `json:"name" binding:"required,min=2,max=100"`
	Email string `json:"email" binding:"required,email,max=255"`
}

type ListResponse struct {
	Items  []User `json:"items"`
	Total  int64  `json:"total"`
	Limit  int    `json:"limit"`
	Offset int    `json:"offset"`
}

// Event is what gets published to Kafka.
type Event struct {
	Type       string    `json:"type"` // e.g. user.created
	User       User      `json:"user"`
	OccurredAt time.Time `json:"occurred_at"`
}

const EventUserCreated = "user.created"
