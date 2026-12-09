package test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	applicationexposure "github.com/Git-cjc/pulsefeed/internal/application/exposure"
	domainexposure "github.com/Git-cjc/pulsefeed/internal/domain/exposure"
	infrajwt "github.com/Git-cjc/pulsefeed/internal/infra/jwt"
	interfaceshttpexposure "github.com/Git-cjc/pulsefeed/internal/interfaces/http/exposure"
	interfaceshttpmiddleware "github.com/Git-cjc/pulsefeed/internal/interfaces/http/middleware"

	"github.com/gin-gonic/gin"
)

type exposureAPIResponse struct {
	Event    exposureEventAPIResponse  `json:"event"`
	Exposure *exposureIndexAPIResponse `json:"exposure"`
}

type exposureEventAPIResponse struct {
	ID           int64     `json:"id"`
	UserID       int64     `json:"user_id"`
	VideoID      int64     `json:"video_id"`
	EventID      string    `json:"event_id"`
	SessionID    string    `json:"session_id"`
	EventVersion int       `json:"event_version"`
	Scene        string    `json:"scene"`
	RequestID    string    `json:"request_id"`
	EventType    string    `json:"event_type"`
	WatchMs      int       `json:"watch_ms"`
	PositionMs   *int      `json:"position_ms"`
	DurationMs   *int      `json:"duration_ms"`
	Completed    bool      `json:"completed"`
	CreatedAt    time.Time `json:"created_at"`
}

type exposureIndexAPIResponse struct {
	UserID         int64     `json:"user_id"`
	VideoID        int64     `json:"video_id"`
	FirstExposedAt time.Time `json:"first_exposed_at"`
	LastExposedAt  time.Time `json:"last_exposed_at"`
	ExposureCount  int       `json:"exposure_count"`
	LastScene      string    `json:"last_scene"`
}

// memoryExposureRepo 是曝光测试用内存仓储，模拟观看流水和曝光聚合索引。
type memoryExposureRepo struct {
	mu                      sync.Mutex
	nextID                  int64
	published               map[int64]bool
	events                  []*domainexposure.ViewEvent
	exposures               map[string]*domainexposure.Exposure
	eventsByID              map[string]*domainexposure.ViewEvent
	eventsByTerminalSession map[string]*domainexposure.ViewEvent
}

type memoryViewEventPublisher struct {
	mu     sync.Mutex
	events []*applicationexposure.ViewEventRecordedEvent
}

func newMemoryExposureRepo() *memoryExposureRepo {
	return &memoryExposureRepo{
		nextID:                  1,
		published:               map[int64]bool{1001: true, 1002: true},
		events:                  []*domainexposure.ViewEvent{},
		exposures:               map[string]*domainexposure.Exposure{},
		eventsByID:              map[string]*domainexposure.ViewEvent{},
		eventsByTerminalSession: map[string]*domainexposure.ViewEvent{},
	}
}

// SaveViewEvent 模拟写入观看流水，并在 exposed 事件时维护聚合索引。
func (r *memoryExposureRepo) SaveViewEvent(ctx context.Context, event *domainexposure.ViewEvent) (*domainexposure.ViewEvent, *domainexposure.Exposure, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.published[event.VideoID] {
		return nil, nil, false, domainexposure.ErrVideoNotFound
	}
	if event.EventVersion >= domainexposure.EventVersionV2 {
		if existing := r.eventsByID[memoryEventIDKey(event.UserID, event.EventID)]; existing != nil {
			if !sameMemoryEvent(existing, event) {
				return nil, nil, false, domainexposure.ErrEventIDConflict
			}
			return r.duplicateResult(existing)
		}
		if event.EventType != domainexposure.EventTypeExposed {
			if existing := r.eventsByTerminalSession[memoryTerminalSessionKey(event.UserID, event.SessionID)]; existing != nil {
				return nil, nil, false, domainexposure.ErrEventIDConflict
			}
		}
	}

	now := time.Now()
	saved := cloneExposureViewEvent(event)
	saved.ID = r.nextID
	r.nextID++
	saved.CreatedAt = now
	r.events = append(r.events, cloneExposureViewEvent(saved))
	if saved.EventVersion >= domainexposure.EventVersionV2 {
		r.eventsByID[memoryEventIDKey(saved.UserID, saved.EventID)] = cloneExposureViewEvent(saved)
		if saved.EventType != domainexposure.EventTypeExposed {
			r.eventsByTerminalSession[memoryTerminalSessionKey(saved.UserID, saved.SessionID)] = cloneExposureViewEvent(saved)
		}
	}

	if !saved.CountsAsExposure() {
		return cloneExposureViewEvent(saved), nil, true, nil
	}

	key := memoryExposureKey(saved.UserID, saved.VideoID)
	exposure, exists := r.exposures[key]
	if !exists {
		exposure = &domainexposure.Exposure{
			ID:             int64(len(r.exposures) + 1),
			UserID:         saved.UserID,
			VideoID:        saved.VideoID,
			FirstExposedAt: saved.CreatedAt,
			LastExposedAt:  saved.CreatedAt,
			ExposureCount:  1,
			LastScene:      saved.Scene,
			CreatedAt:      saved.CreatedAt,
			UpdatedAt:      saved.CreatedAt,
		}
		r.exposures[key] = exposure
		return cloneExposureViewEvent(saved), cloneExposure(exposure), true, nil
	}

	exposure.LastExposedAt = saved.CreatedAt
	exposure.ExposureCount++
	exposure.LastScene = saved.Scene
	exposure.UpdatedAt = saved.CreatedAt
	return cloneExposureViewEvent(saved), cloneExposure(exposure), true, nil
}

func (r *memoryExposureRepo) duplicateResult(event *domainexposure.ViewEvent) (*domainexposure.ViewEvent, *domainexposure.Exposure, bool, error) {
	saved := cloneExposureViewEvent(event)
	if !saved.CountsAsExposure() {
		return saved, nil, false, nil
	}
	return saved, cloneExposure(r.exposures[memoryExposureKey(saved.UserID, saved.VideoID)]), false, nil
}

func (r *memoryExposureRepo) EventCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

func (p *memoryViewEventPublisher) PublishViewEventRecorded(ctx context.Context, event *applicationexposure.ViewEventRecordedEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, event)
	return nil
}

func (p *memoryViewEventPublisher) Events() []*applicationexposure.ViewEventRecordedEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	events := make([]*applicationexposure.ViewEventRecordedEvent, 0, len(p.events))
	for _, event := range p.events {
		cloned := *event
		events = append(events, &cloned)
	}
	return events
}

// TestExposureAPIFlow 覆盖首次曝光、重复曝光聚合和普通观看事件。
func TestExposureAPIFlow(t *testing.T) {
	router, jwtManager, repo := newExposureRouter(t)
	token := signTestToken(t, jwtManager, 42)

	firstResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"timeline","request_id":"req-1","event_type":"exposed","watch_ms":0,"completed":false}`,
		token,
	)
	requireStatus(t, firstResponse, http.StatusCreated)

	var first exposureAPIResponse
	decodeJSON(t, firstResponse, &first)
	if first.Event.ID == 0 || first.Event.UserID != 42 || first.Event.Scene != "timeline" || first.Event.EventType != domainexposure.EventTypeExposed {
		t.Fatalf("unexpected first exposure response: %+v", first)
	}
	if first.Exposure == nil || first.Exposure.ExposureCount != 1 || first.Exposure.LastScene != "timeline" {
		t.Fatalf("unexpected first exposure index: %+v", first.Exposure)
	}

	secondResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"hot","request_id":"req-2","event_type":"exposed","watch_ms":800,"completed":false}`,
		token,
	)
	requireStatus(t, secondResponse, http.StatusCreated)

	var second exposureAPIResponse
	decodeJSON(t, secondResponse, &second)
	if second.Exposure == nil || second.Exposure.ExposureCount != 2 || second.Exposure.LastScene != "hot" {
		t.Fatalf("unexpected repeated exposure index: %+v", second.Exposure)
	}
	if !second.Exposure.FirstExposedAt.Equal(first.Exposure.FirstExposedAt) {
		t.Fatalf("first exposed time changed: first=%s second=%s", first.Exposure.FirstExposedAt, second.Exposure.FirstExposedAt)
	}

	completeResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"recommend","request_id":"req-3","event_type":"complete","watch_ms":12000,"completed":false}`,
		token,
	)
	requireStatus(t, completeResponse, http.StatusCreated)

	var completed exposureAPIResponse
	decodeJSON(t, completeResponse, &completed)
	if completed.Exposure != nil || !completed.Event.Completed || completed.Event.EventType != domainexposure.EventTypeComplete {
		t.Fatalf("unexpected complete response: %+v", completed)
	}
	if repo.EventCount() != 3 {
		t.Fatalf("unexpected event count: %d", repo.EventCount())
	}
}

func TestExposureAPIDeduplicatesV2EventID(t *testing.T) {
	router, jwtManager, repo := newExposureRouter(t)
	token := signTestToken(t, jwtManager, 42)
	body := `{"event_id":"event-001","session_id":"session-001","event_version":2,"video_id":1001,"scene":"recommend","request_id":"req-v2","event_type":"exposed","watch_ms":0,"position_ms":0,"duration_ms":30000}`

	firstResponse := performJSONRequest(router, http.MethodPost, "/api/video-view-events", body, token)
	requireStatus(t, firstResponse, http.StatusCreated)
	var first exposureAPIResponse
	decodeJSON(t, firstResponse, &first)

	secondResponse := performJSONRequest(router, http.MethodPost, "/api/video-view-events", body, token)
	requireStatus(t, secondResponse, http.StatusOK)
	var second exposureAPIResponse
	decodeJSON(t, secondResponse, &second)

	if second.Event.ID != first.Event.ID {
		t.Fatalf("expected duplicate to return original event: first=%d second=%d", first.Event.ID, second.Event.ID)
	}
	if repo.EventCount() != 1 {
		t.Fatalf("expected one persisted event, got %d", repo.EventCount())
	}
	if second.Exposure == nil || second.Exposure.ExposureCount != 1 {
		t.Fatalf("expected one exposure count after retry: %+v", second.Exposure)
	}
}

func TestExposureAPIRejectsConflictingV2EventID(t *testing.T) {
	router, jwtManager, _ := newExposureRouter(t)
	token := signTestToken(t, jwtManager, 42)
	first := `{"event_id":"event-conflict","session_id":"session-conflict","event_version":2,"video_id":1001,"scene":"recommend","request_id":"req-v2","event_type":"play","watch_ms":10000,"position_ms":10000,"duration_ms":30000}`
	conflict := `{"event_id":"event-conflict","session_id":"session-conflict","event_version":2,"video_id":1001,"scene":"recommend","request_id":"req-v2","event_type":"play","watch_ms":11000,"position_ms":11000,"duration_ms":30000}`

	requireStatus(t, performJSONRequest(router, http.MethodPost, "/api/video-view-events", first, token), http.StatusCreated)
	requireStatus(t, performJSONRequest(router, http.MethodPost, "/api/video-view-events", conflict, token), http.StatusConflict)
}

func TestExposureAPIValidatesV2CompletePlayback(t *testing.T) {
	router, jwtManager, repo := newExposureRouter(t)
	token := signTestToken(t, jwtManager, 42)
	invalid := `{"event_id":"event-seek","session_id":"session-seek","event_version":2,"video_id":1001,"scene":"recommend","request_id":"req-v2","event_type":"complete","watch_ms":2000,"position_ms":30000,"duration_ms":30000}`
	valid := `{"event_id":"event-complete","session_id":"session-complete","event_version":2,"video_id":1001,"scene":"recommend","request_id":"req-v2","event_type":"complete","watch_ms":25000,"position_ms":29000,"duration_ms":30000}`

	requireStatus(t, performJSONRequest(router, http.MethodPost, "/api/video-view-events", invalid, token), http.StatusBadRequest)
	requireStatus(t, performJSONRequest(router, http.MethodPost, "/api/video-view-events", valid, token), http.StatusCreated)
	requireStatus(t, performJSONRequest(router, http.MethodPost, "/api/video-view-events", valid, token), http.StatusOK)
	secondEventID := `{"event_id":"event-play-after-complete","session_id":"session-complete","event_version":2,"video_id":1001,"scene":"recommend","request_id":"req-v2","event_type":"play","watch_ms":25000,"position_ms":29000,"duration_ms":30000}`
	requireStatus(t, performJSONRequest(router, http.MethodPost, "/api/video-view-events", secondEventID, token), http.StatusConflict)
	if repo.EventCount() != 1 {
		t.Fatalf("expected duplicate complete to persist once, got %d", repo.EventCount())
	}
}

// TestExposurePublishesViewEvent 覆盖观看行为落库后发布画像更新事件。
func TestExposurePublishesViewEvent(t *testing.T) {
	publisher := &memoryViewEventPublisher{}
	router, jwtManager, _ := newExposureRouterWithPublisher(t, publisher)
	token := signTestToken(t, jwtManager, 42)

	response := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"recommend","request_id":"req-profile","event_type":"complete","watch_ms":15000,"completed":false}`,
		token,
	)
	requireStatus(t, response, http.StatusCreated)

	events := publisher.Events()
	if len(events) != 1 {
		t.Fatalf("unexpected published event count: %d", len(events))
	}
	event := events[0]
	if event.EventID == "" || event.UserID != 42 || event.VideoID != 1001 || event.Scene != "recommend" {
		t.Fatalf("unexpected published event: %+v", event)
	}
	if event.EventType != domainexposure.EventTypeComplete || !event.Completed || event.WatchMs != 15000 {
		t.Fatalf("unexpected behavior payload: %+v", event)
	}

	missingVideoResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":404,"scene":"recommend","event_type":"exposed"}`,
		token,
	)
	requireStatus(t, missingVideoResponse, http.StatusNotFound)
	if len(publisher.Events()) != 1 {
		t.Fatalf("published event after failed save")
	}
}

// TestExposureAPIValidation 覆盖鉴权、参数错误和视频可见性校验。
func TestExposureAPIValidation(t *testing.T) {
	router, jwtManager, _ := newExposureRouter(t)
	token := signTestToken(t, jwtManager, 42)

	unauthorizedResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"timeline","event_type":"exposed"}`,
		"",
	)
	requireStatus(t, unauthorizedResponse, http.StatusUnauthorized)

	emptySceneResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":" ","event_type":"exposed"}`,
		token,
	)
	requireStatus(t, emptySceneResponse, http.StatusBadRequest)

	badEventResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"timeline","event_type":"progress"}`,
		token,
	)
	requireStatus(t, badEventResponse, http.StatusBadRequest)

	negativeWatchResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":1001,"scene":"timeline","event_type":"play","watch_ms":-1}`,
		token,
	)
	requireStatus(t, negativeWatchResponse, http.StatusBadRequest)

	missingVideoResponse := performJSONRequest(
		router,
		http.MethodPost,
		"/api/video-view-events",
		`{"video_id":404,"scene":"timeline","event_type":"exposed"}`,
		token,
	)
	requireStatus(t, missingVideoResponse, http.StatusNotFound)
}

func newExposureRouter(t *testing.T) (*gin.Engine, *infrajwt.Manager, *memoryExposureRepo) {
	return newExposureRouterWithPublisher(t, nil)
}

func newExposureRouterWithPublisher(t *testing.T, publisher applicationexposure.ViewEventPublisher) (*gin.Engine, *infrajwt.Manager, *memoryExposureRepo) {
	t.Helper()

	gin.SetMode(gin.TestMode)
	router := gin.New()

	jwtManager, err := infrajwt.NewManager("test-secret", "15m")
	if err != nil {
		t.Fatalf("new jwt manager: %v", err)
	}

	repo := newMemoryExposureRepo()
	options := []applicationexposure.Option{}
	if publisher != nil {
		options = append(options, applicationexposure.WithViewEventPublisher(publisher))
	}
	service := applicationexposure.New(repo, options...)
	handler := interfaceshttpexposure.New(service)
	authMiddleware := interfaceshttpmiddleware.NewJWTAuth(jwtManager)

	api := router.Group("/api")
	api.POST("/video-view-events", authMiddleware, handler.CreateViewEvent)

	return router, jwtManager, repo
}

func cloneExposureViewEvent(event *domainexposure.ViewEvent) *domainexposure.ViewEvent {
	cloned := *event
	return &cloned
}

func cloneExposure(exposure *domainexposure.Exposure) *domainexposure.Exposure {
	cloned := *exposure
	return &cloned
}

func memoryExposureKey(userID int64, videoID int64) string {
	return fmt.Sprintf("%d:%d", userID, videoID)
}

func memoryEventIDKey(userID int64, eventID string) string {
	return fmt.Sprintf("%d:%s", userID, eventID)
}

func memoryTerminalSessionKey(userID int64, sessionID string) string {
	return fmt.Sprintf("%d:%s", userID, sessionID)
}

func sameMemoryEvent(left *domainexposure.ViewEvent, right *domainexposure.ViewEvent) bool {
	return left.VideoID == right.VideoID && left.EventID == right.EventID && left.SessionID == right.SessionID &&
		left.EventVersion == right.EventVersion && left.Scene == right.Scene && left.RequestID == right.RequestID &&
		left.EventType == right.EventType && left.WatchMs == right.WatchMs && left.Completed == right.Completed &&
		sameMemoryInt(left.PositionMs, right.PositionMs) && sameMemoryInt(left.DurationMs, right.DurationMs)
}

func sameMemoryInt(left *int, right *int) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}
