package interfaceshttpexposure

import (
	"errors"
	applicationexposure "github.com/Git-cjc/pulsefeed/internal/application/exposure"
	domainexposure "github.com/Git-cjc/pulsefeed/internal/domain/exposure"
	interfaceshttpmiddleware "github.com/Git-cjc/pulsefeed/internal/interfaces/http/middleware"
	"net/http"

	"github.com/gin-gonic/gin"
)

type Handler struct {
	service *applicationexposure.Service
}

// New 注入曝光应用服务。
func New(service *applicationexposure.Service) *Handler {
	return &Handler{service: service}
}

// CreateViewEvent 处理视频曝光和观看行为上报。
func (h *Handler) CreateViewEvent(c *gin.Context) {
	userID, ok := userIDFromContext(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid access token"})
		return
	}

	var req createViewEventRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}

	result, err := h.service.RecordViewEvent(
		c.Request.Context(),
		domainexposure.CreateInput{
			UserID: userID, VideoID: req.VideoID, EventID: req.EventID, SessionID: req.SessionID, EventVersion: req.EventVersion,
			Scene: req.Scene, RequestID: req.RequestID, EventType: req.EventType, WatchMs: req.WatchMs,
			PositionMs: req.PositionMs, DurationMs: req.DurationMs, Completed: req.Completed,
		},
	)
	if err != nil {
		writeExposureError(c, err)
		return
	}

	status := http.StatusCreated
	if !result.Created {
		status = http.StatusOK
	}
	c.JSON(status, responseFromResult(result))
}

func responseFromResult(result *applicationexposure.RecordViewEventResult) createViewEventResponse {
	response := createViewEventResponse{
		Event: viewEventResponse{
			ID:           result.Event.ID,
			UserID:       result.Event.UserID,
			VideoID:      result.Event.VideoID,
			EventID:      result.Event.EventID,
			SessionID:    result.Event.SessionID,
			EventVersion: result.Event.EventVersion,
			Scene:        result.Event.Scene,
			RequestID:    result.Event.RequestID,
			EventType:    result.Event.EventType,
			WatchMs:      result.Event.WatchMs,
			PositionMs:   result.Event.PositionMs,
			DurationMs:   result.Event.DurationMs,
			Completed:    result.Event.Completed,
			CreatedAt:    result.Event.CreatedAt,
		},
	}
	response.Created = result.Created
	if result.Exposure != nil {
		response.Exposure = &exposureResponse{
			UserID:         result.Exposure.UserID,
			VideoID:        result.Exposure.VideoID,
			FirstExposedAt: result.Exposure.FirstExposedAt,
			LastExposedAt:  result.Exposure.LastExposedAt,
			ExposureCount:  result.Exposure.ExposureCount,
			LastScene:      result.Exposure.LastScene,
		}
	}
	return response
}

func userIDFromContext(c *gin.Context) (int64, bool) {
	value, exists := c.Get(interfaceshttpmiddleware.ContextUserIDKey)
	if !exists {
		return 0, false
	}
	userID, ok := value.(int64)
	return userID, ok && userID > 0
}

func writeExposureError(c *gin.Context, err error) {
	if errors.Is(err, domainexposure.ErrEventIDConflict) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	if isBadRequestError(err) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if errors.Is(err, domainexposure.ErrVideoNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "video not found"})
		return
	}
	c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
}

func isBadRequestError(err error) bool {
	return errors.Is(err, domainexposure.ErrInvalidUserID) ||
		errors.Is(err, domainexposure.ErrInvalidVideoID) ||
		errors.Is(err, domainexposure.ErrEmptyScene) ||
		errors.Is(err, domainexposure.ErrSceneTooLong) ||
		errors.Is(err, domainexposure.ErrInvalidEventType) ||
		errors.Is(err, domainexposure.ErrRequestIDTooLong) ||
		errors.Is(err, domainexposure.ErrWatchMsNegative) ||
		errors.Is(err, domainexposure.ErrEventIDRequired) ||
		errors.Is(err, domainexposure.ErrEventIDTooLong) ||
		errors.Is(err, domainexposure.ErrSessionIDRequired) ||
		errors.Is(err, domainexposure.ErrSessionIDTooLong) ||
		errors.Is(err, domainexposure.ErrInvalidEventVersion) ||
		errors.Is(err, domainexposure.ErrInvalidPositionMs) ||
		errors.Is(err, domainexposure.ErrInvalidDurationMs) ||
		errors.Is(err, domainexposure.ErrWatchMsExceedsDuration) ||
		errors.Is(err, domainexposure.ErrInvalidCompleteEvent)
}
