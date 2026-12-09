package domainexposure

import "errors"

// 曝光领域错误描述观看上报中的参数和资源状态问题。
var ErrInvalidUserID = errors.New("user id must be positive")
var ErrInvalidVideoID = errors.New("video id must be positive")
var ErrEmptyScene = errors.New("scene is required")
var ErrSceneTooLong = errors.New("scene is too long")
var ErrInvalidEventType = errors.New("event type is invalid")
var ErrRequestIDTooLong = errors.New("request id is too long")
var ErrWatchMsNegative = errors.New("watch ms must be non-negative")
var ErrEventIDRequired = errors.New("event id is required for v2 events")
var ErrEventIDTooLong = errors.New("event id is too long")
var ErrSessionIDRequired = errors.New("session id is required for v2 events")
var ErrSessionIDTooLong = errors.New("session id is too long")
var ErrInvalidEventVersion = errors.New("event version is invalid")
var ErrInvalidPositionMs = errors.New("position ms is invalid")
var ErrInvalidDurationMs = errors.New("duration ms is invalid")
var ErrWatchMsExceedsDuration = errors.New("watch ms exceeds duration")
var ErrInvalidCompleteEvent = errors.New("complete event does not satisfy playback thresholds")
var ErrEventIDConflict = errors.New("event id conflicts with an existing event")
var ErrVideoNotFound = errors.New("video not found")
