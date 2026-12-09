package applicationoutbox

import (
	"context"
	"errors"
	"testing"

	domainoutbox "github.com/Git-cjc/pulsefeed/internal/domain/outbox"
)

func TestPublisherMarksPublishedOnlyAfterConfirmedPublish(t *testing.T) {
	repo := &fakeRepository{claimed: []*domainoutbox.Event{{ID: 1, EventID: "event-1", EventType: domainoutbox.EventTypeVideoPublished, AggregateID: 9, Payload: []byte(`{"event_id":"event-1","video_id":9,"author_id":1}`), LeaseToken: "lease-1"}}}
	publisher := NewPublisher(repo, &fakeMessagePublisher{})
	if _, err := publisher.RunOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if repo.published != "lease-1" {
		t.Fatalf("published lease=%q, want lease-1", repo.published)
	}
}

func TestPublisherReleasesFailedPublishWithBackoff(t *testing.T) {
	repo := &fakeRepository{claimed: []*domainoutbox.Event{{ID: 1, EventID: "event-1", EventType: domainoutbox.EventTypeVideoPublished, AggregateID: 9, Payload: []byte(`{"event_id":"event-1","video_id":9,"author_id":1}`), LeaseToken: "lease-1", RetryCount: 1}}}
	publisher := NewPublisher(repo, &fakeMessagePublisher{err: errors.New("rabbit unavailable")})
	if _, err := publisher.RunOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if repo.released != "lease-1" || repo.delaySeconds != 1 {
		t.Fatalf("released=%q delay=%d", repo.released, repo.delaySeconds)
	}
}

type fakeRepository struct {
	claimed             []*domainoutbox.Event
	published, released string
	delaySeconds        int
}

func (r *fakeRepository) ClaimDue(context.Context, int) ([]*domainoutbox.Event, error) {
	return r.claimed, nil
}
func (r *fakeRepository) MarkPublished(_ context.Context, _ int64, lease string) error {
	r.published = lease
	return nil
}
func (r *fakeRepository) Release(_ context.Context, _ int64, lease string, _ string, delay int) error {
	r.released = lease
	r.delaySeconds = delay
	return nil
}
func (r *fakeRepository) RecoverExpired(context.Context) error { return nil }

type fakeMessagePublisher struct{ err error }

func (p *fakeMessagePublisher) PublishVideoPublishedConfirmed(context.Context, []byte, string) error {
	return p.err
}

func (p *fakeMessagePublisher) PublishVideoDeletedConfirmed(context.Context, []byte, string) error {
	return p.err
}
