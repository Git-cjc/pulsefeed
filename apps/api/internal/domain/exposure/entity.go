package domainexposure

import (
	"strings"
	"time"
)

const (
	EventTypeExposed  = "exposed"
	EventTypePlay     = "play"
	EventTypeComplete = "complete"
	EventTypeSkip     = "skip"

	MaxSceneLength       = 32
	MaxRequestIDLength   = 64
	MaxEventIDLength     = 64
	MaxSessionIDLength   = 64
	EventVersionV1       = 1
	EventVersionV2       = 2
	MaxDurationMs        = 10*60*1000 + 1000
	CompletionRatio      = 0.90
	CompletionWatchRatio = 0.80
	MinCompletionWatchMs = 2000
)

// ViewEvent 保存一次客户端观看行为，适合做行为流水和后续推荐特征。
type ViewEvent struct {
	ID           int64
	UserID       int64
	VideoID      int64
	EventID      string
	SessionID    string
	EventVersion int
	Scene        string
	RequestID    string
	EventType    string
	WatchMs      int
	PositionMs   *int
	DurationMs   *int
	Completed    bool
	CreatedAt    time.Time
}

type CreateInput struct {
	UserID       int64
	VideoID      int64
	EventID      string
	SessionID    string
	EventVersion int
	Scene        string
	RequestID    string
	EventType    string
	WatchMs      int
	PositionMs   *int
	DurationMs   *int
	Completed    bool
}

// Exposure 保存用户看过某个视频的聚合事实，供推荐系统在线去重查询。
type Exposure struct {
	ID             int64
	UserID         int64
	VideoID        int64
	FirstExposedAt time.Time
	LastExposedAt  time.Time
	ExposureCount  int
	LastScene      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// NewViewEvent 创建观看事件并完成基础参数清洗。
func NewViewEvent(userID int64, videoID int64, scene string, requestID string, eventType string, watchMs int, completed bool) (*ViewEvent, error) {
	return NewViewEventWithInput(CreateInput{
		UserID: userID, VideoID: videoID, EventVersion: EventVersionV1, Scene: scene,
		RequestID: requestID, EventType: eventType, WatchMs: watchMs, Completed: completed,
	})
}

func NewViewEventWithInput(input CreateInput) (*ViewEvent, error) {
	if input.UserID <= 0 {
		return nil, ErrInvalidUserID
	}
	if input.VideoID <= 0 {
		return nil, ErrInvalidVideoID
	}

	scene := strings.TrimSpace(strings.ToLower(input.Scene))
	requestID := strings.TrimSpace(input.RequestID)
	eventType := strings.TrimSpace(strings.ToLower(input.EventType))
	eventID := strings.TrimSpace(input.EventID)
	sessionID := strings.TrimSpace(input.SessionID)
	eventVersion := input.EventVersion
	if eventVersion == 0 {
		eventVersion = EventVersionV1
	}
	if scene == "" {
		return nil, ErrEmptyScene
	}
	if len(scene) > MaxSceneLength {
		return nil, ErrSceneTooLong
	}
	if len(requestID) > MaxRequestIDLength {
		return nil, ErrRequestIDTooLong
	}
	if input.WatchMs < 0 {
		return nil, ErrWatchMsNegative
	}
	if !isSupportedEventType(eventType) {
		return nil, ErrInvalidEventType
	}

	if err := validateV2(eventVersion, eventID, sessionID, eventType, input.WatchMs, input.PositionMs, input.DurationMs); err != nil {
		return nil, err
	}

	return &ViewEvent{
		UserID:       input.UserID,
		VideoID:      input.VideoID,
		EventID:      eventID,
		SessionID:    sessionID,
		EventVersion: eventVersion,
		Scene:        scene,
		RequestID:    requestID,
		EventType:    eventType,
		WatchMs:      input.WatchMs,
		PositionMs:   cloneInt(input.PositionMs),
		DurationMs:   cloneInt(input.DurationMs),
		Completed:    input.Completed || eventType == EventTypeComplete,
	}, nil
}

// RestoreViewEvent 从数据库恢复观看事件。
func RestoreViewEvent(id int64, userID int64, videoID int64, scene string, requestID string, eventType string, watchMs int, completed bool, createdAt time.Time) *ViewEvent {
	return &ViewEvent{
		ID:        id,
		UserID:    userID,
		VideoID:   videoID,
		Scene:     strings.TrimSpace(scene),
		RequestID: strings.TrimSpace(requestID),
		EventType: strings.TrimSpace(eventType),
		WatchMs:   watchMs,
		Completed: completed,
		CreatedAt: createdAt,
	}
}

func RestoreViewEventV2(id int64, userID int64, videoID int64, eventID string, sessionID string, eventVersion int, scene string, requestID string, eventType string, watchMs int, positionMs *int, durationMs *int, completed bool, createdAt time.Time) *ViewEvent {
	return &ViewEvent{
		ID: id, UserID: userID, VideoID: videoID, EventID: strings.TrimSpace(eventID), SessionID: strings.TrimSpace(sessionID), EventVersion: eventVersion,
		Scene: strings.TrimSpace(scene), RequestID: strings.TrimSpace(requestID), EventType: strings.TrimSpace(eventType), WatchMs: watchMs,
		PositionMs: cloneInt(positionMs), DurationMs: cloneInt(durationMs), Completed: completed, CreatedAt: createdAt,
	}
}

// RestoreExposure 从数据库恢复曝光聚合事实。
func RestoreExposure(id int64, userID int64, videoID int64, firstExposedAt time.Time, lastExposedAt time.Time, exposureCount int, lastScene string, createdAt time.Time, updatedAt time.Time) *Exposure {
	return &Exposure{
		ID:             id,
		UserID:         userID,
		VideoID:        videoID,
		FirstExposedAt: firstExposedAt,
		LastExposedAt:  lastExposedAt,
		ExposureCount:  exposureCount,
		LastScene:      strings.TrimSpace(lastScene),
		CreatedAt:      createdAt,
		UpdatedAt:      updatedAt,
	}
}

// CountsAsExposure 判断当前事件是否写入曝光聚合索引。
func (e *ViewEvent) CountsAsExposure() bool {
	return e != nil && e.EventType == EventTypeExposed
}

func isSupportedEventType(eventType string) bool {
	switch eventType {
	case EventTypeExposed, EventTypePlay, EventTypeComplete, EventTypeSkip:
		return true
	default:
		return false
	}
}

func validateV2(eventVersion int, eventID string, sessionID string, eventType string, watchMs int, positionMs *int, durationMs *int) error {
	if eventVersion < EventVersionV1 || eventVersion > EventVersionV2 {
		return ErrInvalidEventVersion
	}
	if eventVersion != EventVersionV2 {
		return nil
	}
	if eventID == "" {
		return ErrEventIDRequired
	}
	if len(eventID) > MaxEventIDLength {
		return ErrEventIDTooLong
	}
	if sessionID == "" {
		return ErrSessionIDRequired
	}
	if len(sessionID) > MaxSessionIDLength {
		return ErrSessionIDTooLong
	}
	if eventType == EventTypeExposed {
		return nil
	}
	if positionMs == nil || *positionMs < 0 {
		return ErrInvalidPositionMs
	}
	if durationMs == nil || *durationMs <= 0 || *durationMs > MaxDurationMs {
		return ErrInvalidDurationMs
	}
	if *positionMs > *durationMs+1000 {
		return ErrInvalidPositionMs
	}
	if watchMs > *durationMs+1000 {
		return ErrWatchMsExceedsDuration
	}
	if eventType == EventTypeComplete {
		minimumWatch := int(float64(*durationMs) * CompletionWatchRatio)
		if minimumWatch < MinCompletionWatchMs {
			minimumWatch = MinCompletionWatchMs
		}
		if float64(*positionMs) < float64(*durationMs)*CompletionRatio || watchMs < minimumWatch {
			return ErrInvalidCompleteEvent
		}
	}
	return nil
}

func cloneInt(value *int) *int {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}
