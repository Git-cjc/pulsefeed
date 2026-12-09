package applicationvideo

import (
	"context"
	domainfeed "github.com/Git-cjc/pulsefeed/internal/domain/feed"
	inframetrics "github.com/Git-cjc/pulsefeed/internal/infra/metrics"
	"time"
)

type DeletedEventConsumer interface {
	ConsumeVideoDeleted(ctx context.Context, handler func(context.Context, *DeletedEvent) error) error
}

type DeletedVideoIndexCache interface {
	DeleteVideoCache(ctx context.Context, videoID int64) error
	RemoveInboxItems(ctx context.Context, authorID int64, userIDs []int64, item *domainfeed.FeedPageItem) error
	RemoveAuthorOutboxItem(ctx context.Context, authorID int64, item *domainfeed.FeedPageItem) error
	BumpTimelinePageVersion(ctx context.Context) error
}

type VideoDeletionWorker struct {
	repo      FanoutRepository
	consumer  DeletedEventConsumer
	cache     DeletedVideoIndexCache
	batchSize int
}

type VideoDeletionWorkerOption func(*VideoDeletionWorker)

func NewVideoDeletionWorker(repo FanoutRepository, consumer DeletedEventConsumer, cache DeletedVideoIndexCache, options ...VideoDeletionWorkerOption) *VideoDeletionWorker {
	worker := &VideoDeletionWorker{repo: repo, consumer: consumer, cache: cache, batchSize: defaultFollowerBatchSize}
	for _, option := range options {
		option(worker)
	}
	return worker
}

func WithDeletionBatchSize(size int) VideoDeletionWorkerOption {
	return func(w *VideoDeletionWorker) {
		if size > 0 {
			w.batchSize = size
		}
	}
}

func (w *VideoDeletionWorker) Start(ctx context.Context) error {
	if w == nil || w.consumer == nil {
		return nil
	}
	return w.consumer.ConsumeVideoDeleted(ctx, w.HandleVideoDeleted)
}

// HandleVideoDeleted only performs idempotent Redis operations. Any failure is
// returned so RabbitMQ requeues the durable outbox event for another attempt.
func (w *VideoDeletionWorker) HandleVideoDeleted(ctx context.Context, event *DeletedEvent) (err error) {
	start := time.Now()
	defer func() { inframetrics.ObserveWorkerJob("video_deleted_cleanup", time.Since(start), err) }()

	if event == nil || event.VideoID <= 0 || event.AuthorID <= 0 || event.PublishedAt.IsZero() {
		return nil
	}
	if w.cache == nil {
		return nil
	}
	if err = w.cache.DeleteVideoCache(ctx, event.VideoID); err != nil {
		return err
	}
	if err = w.cache.BumpTimelinePageVersion(ctx); err != nil {
		return err
	}

	item := &domainfeed.FeedPageItem{VideoID: event.VideoID, AuthorID: event.AuthorID, PublishedAt: event.PublishedAt}
	if err = w.cache.RemoveAuthorOutboxItem(ctx, event.AuthorID, item); err != nil {
		return err
	}
	if w.repo == nil {
		return nil
	}

	cursor := int64(0)
	for {
		var followerIDs []int64
		followerIDs, err = w.repo.ListFollowerIDs(ctx, event.AuthorID, cursor, w.batchSize)
		if err != nil {
			return err
		}
		if len(followerIDs) == 0 {
			return nil
		}
		if err = w.cache.RemoveInboxItems(ctx, event.AuthorID, followerIDs, item); err != nil {
			return err
		}
		cursor = followerIDs[len(followerIDs)-1]
		if len(followerIDs) < w.batchSize {
			return nil
		}
	}
}
