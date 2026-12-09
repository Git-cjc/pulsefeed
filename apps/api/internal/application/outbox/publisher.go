package applicationoutbox

import (
	"context"
	"fmt"
	"time"

	domainoutbox "github.com/Git-cjc/pulsefeed/internal/domain/outbox"
)

type MessagePublisher interface {
	PublishVideoPublishedConfirmed(ctx context.Context, payload []byte, eventID string) error
	PublishVideoDeletedConfirmed(ctx context.Context, payload []byte, eventID string) error
}

type Publisher struct {
	repo      domainoutbox.Repository
	publisher MessagePublisher
}

func NewPublisher(repo domainoutbox.Repository, publisher MessagePublisher) *Publisher {
	return &Publisher{repo: repo, publisher: publisher}
}

func (p *Publisher) RunOnce(ctx context.Context, limit int) (int, error) {
	if p == nil || p.repo == nil || p.publisher == nil {
		return 0, nil
	}
	if err := p.repo.RecoverExpired(ctx); err != nil {
		return 0, err
	}
	events, err := p.repo.ClaimDue(ctx, limit)
	if err != nil {
		return 0, err
	}
	for _, event := range events {
		var publishErr error
		switch event.EventType {
		case domainoutbox.EventTypeVideoPublished:
			publishErr = p.publisher.PublishVideoPublishedConfirmed(ctx, event.Payload, event.EventID)
		case domainoutbox.EventTypeVideoDeleted:
			publishErr = p.publisher.PublishVideoDeletedConfirmed(ctx, event.Payload, event.EventID)
		default:
			_ = p.repo.Release(ctx, event.ID, event.LeaseToken, "unsupported event type", 30)
			continue
		}
		if publishErr != nil {
			_ = p.repo.Release(ctx, event.ID, event.LeaseToken, publishErr.Error(), retryDelaySeconds(event.RetryCount))
			continue
		}
		if err := p.repo.MarkPublished(ctx, event.ID, event.LeaseToken); err != nil {
			return 0, fmt.Errorf("mark outbox event %d published: %w", event.ID, err)
		}
	}
	return len(events), nil
}

func retryDelaySeconds(retryCount int) int {
	if retryCount <= 1 {
		return 1
	}
	if retryCount >= 6 {
		return 30
	}
	return 1 << (retryCount - 1)
}
func (p *Publisher) Start(ctx context.Context, interval time.Duration) {
	if p == nil {
		return
	}
	if interval <= 0 {
		interval = time.Second
	}
	go func() {
		_, _ = p.RunOnce(ctx, 50)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = p.RunOnce(ctx, 50)
			}
		}
	}()
}
