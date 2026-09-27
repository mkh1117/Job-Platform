package job

import (
	"encoding/json"
	"time"
)

type Job struct {
	ID          int64           `gorm:"primaryKey" json:"id"`
	Type        string          `gorm:"size:100;not null;index" json:"type"`
	Payload     json.RawMessage `gorm:"type:jsonb;not null" json:"payload"`
	Status      Status          `gorm:"size:20;not null;index" json:"status"`
	Priority    int             `gorm:"not null;default:0" json:"priority"`
	Attempts    int             `gorm:"not null;default:0" json:"attempts"`
	MaxAttempts int             `gorm:"not null;default:3" json:"max_attempts"`

	ScheduledAt *time.Time `json:"scheduled_at,omitempty"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	FailedAt    *time.Time `json:"failed_at,omitempty"`

	WorkerID   *string    `json:"worker_id,omitempty"`
	LeaseToken *string    `json:"-"`
	LeaseUntil *time.Time `json:"lease_until,omitempty"`

	Error *string `json:"error,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}