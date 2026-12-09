package infraoutbox

import "time"

type EventModel struct {
	ID            int64      `gorm:"column:id;primaryKey;autoIncrement"`
	EventID       string     `gorm:"column:event_id;size:64;not null;uniqueIndex:uk_event_id"`
	EventType     string     `gorm:"column:event_type;size:64;not null;index:idx_status_attempt,priority:1"`
	AggregateID   int64      `gorm:"column:aggregate_id;not null;index:idx_aggregate"`
	Payload       string     `gorm:"column:payload;type:json;not null"`
	Status        string     `gorm:"column:status;size:16;not null;index:idx_status_attempt,priority:2;index:idx_status_locked,priority:1"`
	RetryCount    int        `gorm:"column:retry_count;not null;default:0"`
	LeaseToken    string     `gorm:"column:lease_token;size:64;not null;default:'';index:idx_lease_token"`
	LockedAt      *time.Time `gorm:"column:locked_at;index:idx_status_locked,priority:2"`
	NextAttemptAt time.Time  `gorm:"column:next_attempt_at;not null;index:idx_status_attempt,priority:3"`
	CreatedAt     time.Time  `gorm:"column:created_at;autoCreateTime"`
	PublishedAt   *time.Time `gorm:"column:published_at"`
	LastError     string     `gorm:"column:last_error;type:text"`
}

func (EventModel) TableName() string { return "outbox_events" }
