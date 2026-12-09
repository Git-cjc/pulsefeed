package infraoutbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	domainoutbox "github.com/Git-cjc/pulsefeed/internal/domain/outbox"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Repository struct{ db *gorm.DB }

func New(db *gorm.DB) *Repository { return &Repository{db: db} }
func (r *Repository) ClaimDue(ctx context.Context, limit int) ([]*domainoutbox.Event, error) {
	if limit <= 0 {
		return []*domainoutbox.Event{}, nil
	}
	claimed := []*domainoutbox.Event{}
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []EventModel
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).Where("status = ? AND next_attempt_at <= ?", domainoutbox.StatusPending, time.Now().UTC()).Order("id ASC").Limit(limit).Find(&rows).Error; err != nil {
			return err
		}
		for i := range rows {
			lease := newLeaseToken()
			now := time.Now().UTC()
			if err := tx.Model(&EventModel{}).Where("id = ? AND status = ?", rows[i].ID, domainoutbox.StatusPending).Updates(map[string]any{"status": domainoutbox.StatusPublishing, "lease_token": lease, "locked_at": now, "retry_count": gorm.Expr("retry_count + 1")}).Error; err != nil {
				return err
			}
			rows[i].Status, rows[i].LeaseToken, rows[i].LockedAt, rows[i].RetryCount = domainoutbox.StatusPublishing, lease, &now, rows[i].RetryCount+1
			claimed = append(claimed, restore(rows[i]))
		}
		return nil
	})
	return claimed, err
}
func (r *Repository) MarkPublished(ctx context.Context, id int64, lease string) error {
	now := time.Now().UTC()
	result := r.db.WithContext(ctx).Model(&EventModel{}).Where("id = ? AND status = ? AND lease_token = ?", id, domainoutbox.StatusPublishing, lease).Updates(map[string]any{"status": domainoutbox.StatusPublished, "published_at": now, "locked_at": nil, "lease_token": "", "last_error": ""})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}
func (r *Repository) Release(ctx context.Context, id int64, lease, lastError string, delaySeconds int) error {
	next := time.Now().UTC().Add(time.Duration(delaySeconds) * time.Second)
	result := r.db.WithContext(ctx).Model(&EventModel{}).Where("id = ? AND status = ? AND lease_token = ?", id, domainoutbox.StatusPublishing, lease).Updates(map[string]any{"status": domainoutbox.StatusPending, "next_attempt_at": next, "locked_at": nil, "lease_token": "", "last_error": lastError})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}
func (r *Repository) RecoverExpired(ctx context.Context) error {
	cutoff := time.Now().UTC().Add(-time.Minute)
	return r.db.WithContext(ctx).Model(&EventModel{}).Where("status = ? AND locked_at < ?", domainoutbox.StatusPublishing, cutoff).Updates(map[string]any{"status": domainoutbox.StatusPending, "locked_at": nil, "lease_token": "", "next_attempt_at": time.Now().UTC()}).Error
}
func restore(m EventModel) *domainoutbox.Event {
	return &domainoutbox.Event{ID: m.ID, EventID: m.EventID, EventType: m.EventType, AggregateID: m.AggregateID, Payload: []byte(m.Payload), Status: m.Status, RetryCount: m.RetryCount, LeaseToken: m.LeaseToken, LockedAt: m.LockedAt, NextAttemptAt: m.NextAttemptAt, CreatedAt: m.CreatedAt, PublishedAt: m.PublishedAt, LastError: m.LastError}
}
func newLeaseToken() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err == nil {
		return hex.EncodeToString(b)
	}
	return time.Now().UTC().Format("20060102150405.000000000")
}
