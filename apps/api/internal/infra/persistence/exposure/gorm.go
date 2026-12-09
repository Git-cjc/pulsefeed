package infraexposure

import (
	"context"
	"errors"
	domainexposure "github.com/Git-cjc/pulsefeed/internal/domain/exposure"
	domainvideo "github.com/Git-cjc/pulsefeed/internal/domain/video"
	infravideo "github.com/Git-cjc/pulsefeed/internal/infra/persistence/video"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Repository struct {
	db *gorm.DB
}

func New(db *gorm.DB) *Repository {
	return &Repository{db: db}
}

// SaveViewEvent 写入观看行为，并在 exposed 事件时 upsert 用户视频曝光聚合。
func (r *Repository) SaveViewEvent(ctx context.Context, event *domainexposure.ViewEvent) (*domainexposure.ViewEvent, *domainexposure.Exposure, bool, error) {
	var eventModel ViewEventModel
	var exposureModel ExposureModel
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := ensurePublishedVideo(tx, event.VideoID); err != nil {
			return err
		}

		eventModel = ViewEventModel{
			UserID:            event.UserID,
			VideoID:           event.VideoID,
			EventID:           stringPtr(event.EventID),
			SessionID:         stringPtr(event.SessionID),
			TerminalSessionID: terminalSessionID(event),
			EventVersion:      event.EventVersion,
			Scene:             event.Scene,
			RequestID:         stringPtr(event.RequestID),
			EventType:         event.EventType,
			WatchMs:           event.WatchMs,
			PositionMs:        cloneInt(event.PositionMs),
			DurationMs:        cloneInt(event.DurationMs),
			Completed:         event.Completed,
		}
		if err := tx.Create(&eventModel).Error; err != nil {
			return err
		}

		if !event.CountsAsExposure() {
			return nil
		}

		exposureModel = ExposureModel{
			UserID:         event.UserID,
			VideoID:        event.VideoID,
			FirstExposedAt: eventModel.CreatedAt,
			LastExposedAt:  eventModel.CreatedAt,
			ExposureCount:  1,
			LastScene:      event.Scene,
		}
		if err := tx.Clauses(clause.OnConflict{
			Columns: []clause.Column{
				{Name: "user_id"},
				{Name: "video_id"},
			},
			DoUpdates: clause.Assignments(map[string]any{
				"last_exposed_at": gorm.Expr("VALUES(last_exposed_at)"),
				"exposure_count":  gorm.Expr("exposure_count + 1"),
				"last_scene":      gorm.Expr("VALUES(last_scene)"),
				"updated_at":      gorm.Expr("VALUES(updated_at)"),
			}),
		}).Create(&exposureModel).Error; err != nil {
			return err
		}

		return tx.Where("user_id = ? AND video_id = ?", event.UserID, event.VideoID).Take(&exposureModel).Error
	})
	if err != nil {
		if isDuplicateKeyError(err) && event.EventVersion >= domainexposure.EventVersionV2 {
			return r.loadDuplicate(ctx, event)
		}
		return nil, nil, false, mapExposureError(err)
	}

	savedEvent := restoreViewEvent(eventModel)
	var exposure *domainexposure.Exposure
	if event.CountsAsExposure() {
		exposure = restoreExposure(exposureModel)
	}
	return savedEvent, exposure, true, nil
}

func (r *Repository) loadDuplicate(ctx context.Context, event *domainexposure.ViewEvent) (*domainexposure.ViewEvent, *domainexposure.Exposure, bool, error) {
	var existing ViewEventModel
	query := r.db.WithContext(ctx).Where("user_id = ? AND event_id = ?", event.UserID, event.EventID)
	if err := query.Take(&existing).Error; err != nil {
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, false, err
		}
		if !isTerminalEvent(event) {
			return nil, nil, false, gorm.ErrRecordNotFound
		}
		if err := r.db.WithContext(ctx).
			Where("user_id = ? AND terminal_session_id = ?", event.UserID, event.SessionID).
			Take(&existing).Error; err != nil {
			return nil, nil, false, err
		}
	}

	saved := restoreViewEvent(existing)
	if !sameEvent(saved, event) {
		return nil, nil, false, domainexposure.ErrEventIDConflict
	}
	var exposure *domainexposure.Exposure
	if saved.CountsAsExposure() {
		var model ExposureModel
		if err := r.db.WithContext(ctx).Where("user_id = ? AND video_id = ?", saved.UserID, saved.VideoID).Take(&model).Error; err != nil {
			return nil, nil, false, err
		}
		exposure = restoreExposure(model)
	}
	return saved, exposure, false, nil
}

func ensurePublishedVideo(tx *gorm.DB, videoID int64) error {
	var video infravideo.VideoModel
	err := tx.Select("id").
		Where("id = ? AND status = ?", videoID, domainvideo.StatusPublished).
		Take(&video).
		Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domainexposure.ErrVideoNotFound
		}
		return err
	}
	return nil
}

func restoreViewEvent(model ViewEventModel) *domainexposure.ViewEvent {
	return domainexposure.RestoreViewEventV2(
		model.ID,
		model.UserID,
		model.VideoID,
		stringValue(model.EventID),
		stringValue(model.SessionID),
		model.EventVersion,
		model.Scene,
		stringValue(model.RequestID),
		model.EventType,
		model.WatchMs,
		cloneInt(model.PositionMs),
		cloneInt(model.DurationMs),
		model.Completed,
		model.CreatedAt,
	)
}

func restoreExposure(model ExposureModel) *domainexposure.Exposure {
	return domainexposure.RestoreExposure(
		model.ID,
		model.UserID,
		model.VideoID,
		model.FirstExposedAt,
		model.LastExposedAt,
		model.ExposureCount,
		model.LastScene,
		model.CreatedAt,
		model.UpdatedAt,
	)
}

func stringPtr(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func terminalSessionID(event *domainexposure.ViewEvent) *string {
	if !isTerminalEvent(event) {
		return nil
	}
	return stringPtr(event.SessionID)
}

func isTerminalEvent(event *domainexposure.ViewEvent) bool {
	return event != nil && event.EventVersion >= domainexposure.EventVersionV2 && !event.CountsAsExposure()
}

func cloneInt(value *int) *int {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func sameEvent(left *domainexposure.ViewEvent, right *domainexposure.ViewEvent) bool {
	if left == nil || right == nil {
		return false
	}
	return left.UserID == right.UserID &&
		left.VideoID == right.VideoID &&
		left.EventID == right.EventID &&
		left.SessionID == right.SessionID &&
		left.EventVersion == right.EventVersion &&
		left.Scene == right.Scene &&
		left.RequestID == right.RequestID &&
		left.EventType == right.EventType &&
		left.WatchMs == right.WatchMs &&
		left.Completed == right.Completed &&
		sameInt(left.PositionMs, right.PositionMs) &&
		sameInt(left.DurationMs, right.DurationMs)
}

func sameInt(left *int, right *int) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func mapExposureError(err error) error {
	if errors.Is(err, domainexposure.ErrVideoNotFound) {
		return err
	}
	if isDuplicateKeyError(err) {
		return err
	}
	return err
}

func isDuplicateKeyError(err error) bool {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}
