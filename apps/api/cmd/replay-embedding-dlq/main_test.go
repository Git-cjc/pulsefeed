package main

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestMatchesTargetByVideoIDForHistoricalMessageWithoutMessageID(t *testing.T) {
	delivery := amqp.Delivery{Body: []byte(`{"video_id":9001}`)}
	matched, videoID, err := matchesTarget(delivery, replayTarget{videoID: 9001})
	if err != nil {
		t.Fatalf("matchesTarget returned error: %v", err)
	}
	if !matched || videoID != 9001 {
		t.Fatalf("matched=%v videoID=%d, want true and 9001", matched, videoID)
	}
}

func TestMatchesTargetRequiresBothSelectorsWhenBothProvided(t *testing.T) {
	delivery := amqp.Delivery{MessageId: "different", Body: []byte(`{"video_id":9001}`)}
	matched, _, err := matchesTarget(delivery, replayTarget{messageID: "expected", videoID: 9001})
	if err != nil {
		t.Fatalf("matchesTarget returned error: %v", err)
	}
	if matched {
		t.Fatal("message with a different MessageId must not match")
	}
}

func TestMatchesTargetRejectsBodyWithoutVideoID(t *testing.T) {
	delivery := amqp.Delivery{Body: []byte(`{"event_id":"legacy"}`)}
	_, _, err := matchesTarget(delivery, replayTarget{videoID: 9001})
	if err == nil {
		t.Fatal("expected malformed historical message to return an error")
	}
}
