package test

import (
	"context"
	"errors"
	"testing"
	"time"

	applicationexposure "github.com/Git-cjc/pulsefeed/internal/application/exposure"
)

type capturingViewEventConsumer struct {
	handler func(context.Context, *applicationexposure.ViewEventRecordedEvent) error
}

func (c *capturingViewEventConsumer) ConsumeViewEventRecorded(_ context.Context, handler func(context.Context, *applicationexposure.ViewEventRecordedEvent) error) error {
	c.handler = handler
	return nil
}

func TestViewEventWorkerSubscribesAndAcknowledgesEvents(t *testing.T) {
	consumer := &capturingViewEventConsumer{}
	worker := applicationexposure.NewViewEventWorker(consumer)
	if err := worker.Start(context.Background()); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	if consumer.handler == nil {
		t.Fatal("expected worker to subscribe to view event queue")
	}

	valid := &applicationexposure.ViewEventRecordedEvent{
		EventID:     "view-event-1",
		ViewEventID: 1,
		UserID:      2,
		VideoID:     3,
		Scene:       "recommend",
		EventType:   "exposed",
		RecordedAt:  time.Now(),
		OccurredAt:  time.Now(),
	}
	if err := consumer.handler(context.Background(), valid); err != nil {
		t.Fatalf("valid event should be acknowledged: %v", err)
	}
	if err := consumer.handler(context.Background(), valid); err != nil {
		t.Fatalf("duplicate event should be acknowledged without another exposure write: %v", err)
	}

	if err := consumer.handler(context.Background(), &applicationexposure.ViewEventRecordedEvent{}); !errors.Is(err, applicationexposure.ErrNonRetryableViewEvent) {
		t.Fatalf("invalid event error = %v, want non-retryable error", err)
	}
}

func TestViewEventWorkerTestFailureIsBounded(t *testing.T) {
	worker := applicationexposure.NewViewEventWorker(nil, applicationexposure.WithTestFailures(2))
	event := &applicationexposure.ViewEventRecordedEvent{EventID: "failure-test", ViewEventID: 1, UserID: 2, VideoID: 3, Scene: "recommend", EventType: "exposed", RecordedAt: time.Now(), OccurredAt: time.Now()}
	if err := worker.HandleViewEventRecorded(context.Background(), event); err == nil {
		t.Fatal("first configured failure should be retryable")
	}
	if err := worker.HandleViewEventRecorded(context.Background(), event); err == nil {
		t.Fatal("second configured failure should be retryable")
	}
	if err := worker.HandleViewEventRecorded(context.Background(), event); err != nil {
		t.Fatalf("worker should recover after configured failures: %v", err)
	}
}
