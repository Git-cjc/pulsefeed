package inframq

import (
	"errors"
	applicationembedding "github.com/Git-cjc/pulsefeed/internal/application/embedding"
	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestVideoPublishedHeadersCarryVideoID(t *testing.T) {
	headers := videoPublishedHeaders(&applicationvideo.PublishedEvent{VideoID: 9001})
	if got, ok := headers["video_id"].(int64); !ok || got != 9001 {
		t.Fatalf("video_id header = %#v, want int64(9001)", headers["video_id"])
	}
}

func TestNextViewEventFailureRouteRetriesThreeTimesThenDeadLetters(t *testing.T) {
	tests := []struct {
		name        string
		headers     amqp.Table
		wantRoute   string
		wantRetries int
	}{
		{name: "first failure", headers: amqp.Table{}, wantRoute: defaultViewEventRecordedRetryRouting, wantRetries: 1},
		{name: "third retry", headers: amqp.Table{viewEventRetryCountHeader: int32(2)}, wantRoute: defaultViewEventRecordedRetryRouting, wantRetries: 3},
		{name: "retry limit reached", headers: amqp.Table{viewEventRetryCountHeader: int32(3)}, wantRoute: defaultViewEventRecordedDLQRouting, wantRetries: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			routing, headers := nextViewEventFailureRoute(tt.headers)
			if routing != tt.wantRoute {
				t.Fatalf("routing = %q, want %q", routing, tt.wantRoute)
			}
			if got := viewEventRetryCount(headers); got != tt.wantRetries {
				t.Fatalf("retry count = %d, want %d", got, tt.wantRetries)
			}
		})
	}
}

func TestEmbeddingPermanentErrorsBypassRetry(t *testing.T) {
	if !isPermanentEmbeddingError(applicationembedding.ErrInvalidBGEResponse) {
		t.Fatal("invalid response must be permanent")
	}
	if isPermanentEmbeddingError(applicationembedding.ErrBGEUnavailable) {
		t.Fatal("unavailable must retry")
	}
	if isPermanentEmbeddingError(errors.New("database unavailable")) {
		t.Fatal("unknown infrastructure error must retry")
	}
}

func TestNextEmbeddingFailureRouteRetriesThreeTimesThenDeadLetters(t *testing.T) {
	route, headers := nextEmbeddingFailureRoute(amqp.Table{})
	if route != defaultVideoEmbeddingRetryRouting || embeddingRetryCount(headers) != 1 {
		t.Fatalf("first retry = %q %#v", route, headers)
	}
	route, headers = nextEmbeddingFailureRoute(amqp.Table{embeddingRetryCountHeader: int32(3)})
	if route != defaultVideoEmbeddingDLQRouting || embeddingRetryCount(headers) != 3 {
		t.Fatalf("dead letter = %q %#v", route, headers)
	}
}
