package domain

import "time"

// Mode says who decides about reservations right now.
type Mode string

const (
	ModeRedis     Mode = "redis"
	ModeDraining  Mode = "draining"  // leaving redis: wait until MySQL has every event
	ModeDatabase  Mode = "database"  // MySQL decides, with a limit
	ModeRefilling Mode = "refilling" // leaving database: Redis gets its last rows
)

// Modes lists every mode, for metrics.
var Modes = []Mode{ModeRedis, ModeDraining, ModeDatabase, ModeRefilling}

// ServiceState is one row (id 1) shared by every running copy of Zion.
type ServiceState struct {
	ID   uint8 `gorm:"primaryKey;autoIncrement:false"`
	Mode Mode  `gorm:"type:enum('redis','draining','database','refilling');not null"`
	// Epoch goes up on every refill. Redis keys and Kafka events carry it, so
	// anything left over from before a switch is recognised and ignored.
	Epoch uint64 `gorm:"not null"`
	// RedisRunID identifies the Redis process that was refilled. Another id
	// means Redis restarted or failed over and its data can't be trusted.
	RedisRunID string    `gorm:"size:64;not null;default:''"`
	ChangedAt  time.Time `gorm:"type:datetime(3);not null"`
}

func (ServiceState) TableName() string { return "service_state" }

// AcceptsEvents reports whether an event of this epoch may still be stored.
// After draining ended, a late event belongs to a caller who was told to try
// again, so it is dropped.
func (s ServiceState) AcceptsEvents(epoch uint64) bool {
	return epoch == s.Epoch && (s.Mode == ModeRedis || s.Mode == ModeDraining)
}
