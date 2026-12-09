package domainoutbox

import (
	"encoding/json"
	domainvideo "github.com/Git-cjc/pulsefeed/internal/domain/video"
	"time"
)

const EventTypeVideoPublished = "video.published"
const EventTypeVideoDeleted = "video.deleted"
const StatusPending = "pending"
const StatusPublishing = "publishing"
const StatusPublished = "published"

type Event struct {
	ID            int64
	EventID       string
	EventType     string
	AggregateID   int64
	Payload       []byte
	Status        string
	RetryCount    int
	LeaseToken    string
	LockedAt      *time.Time
	NextAttemptAt time.Time
	CreatedAt     time.Time
	PublishedAt   *time.Time
	LastError     string
}

func BuildVideoPublishedPayload(eventID string, video *domainvideo.Video) ([]byte, error) {
	return json.Marshal(struct {
		EventID     string     `json:"event_id"`
		VideoID     int64      `json:"video_id"`
		AuthorID    int64      `json:"author_id"`
		Title       string     `json:"title"`
		Description string     `json:"description"`
		MediaURL    string     `json:"media_url"`
		CoverURL    string     `json:"cover_url"`
		PublishedAt *time.Time `json:"published_at"`
		OccurredAt  time.Time  `json:"occurred_at"`
	}{eventID, video.ID, video.AuthorID, video.Title, video.Description, video.MediaURL, video.CoverURL, video.PublishedAt, time.Now().UTC()})
}

func BuildVideoDeletedPayload(eventID string, video *domainvideo.Video) ([]byte, error) {
	return json.Marshal(struct {
		EventID     string     `json:"event_id"`
		VideoID     int64      `json:"video_id"`
		AuthorID    int64      `json:"author_id"`
		PublishedAt *time.Time `json:"published_at"`
		OccurredAt  time.Time  `json:"occurred_at"`
	}{eventID, video.ID, video.AuthorID, video.PublishedAt, time.Now().UTC()})
}
