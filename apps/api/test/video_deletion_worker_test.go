package test

import (
	"context"
	"errors"
	"testing"
	"time"

	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	domainfeed "github.com/Git-cjc/pulsefeed/internal/domain/feed"
)

type memoryDeletionIndex struct {
	deletedVideoIDs []int64
	inboxUsers      []int64
	outboxVideoID   int64
	timelineBumps   int
	err             error
}

func (i *memoryDeletionIndex) DeleteVideoCache(_ context.Context, videoID int64) error {
	if i.err != nil {
		return i.err
	}
	i.deletedVideoIDs = append(i.deletedVideoIDs, videoID)
	return nil
}

func (i *memoryDeletionIndex) RemoveInboxItems(_ context.Context, _ int64, userIDs []int64, _ *domainfeed.FeedPageItem) error {
	if i.err != nil {
		return i.err
	}
	i.inboxUsers = append(i.inboxUsers, userIDs...)
	return nil
}

func (i *memoryDeletionIndex) RemoveAuthorOutboxItem(_ context.Context, _ int64, item *domainfeed.FeedPageItem) error {
	if i.err != nil {
		return i.err
	}
	i.outboxVideoID = item.VideoID
	return nil
}

func (i *memoryDeletionIndex) BumpTimelinePageVersion(context.Context) error {
	if i.err != nil {
		return i.err
	}
	i.timelineBumps++
	return nil
}

func TestVideoDeletionWorkerRemovesCachesAndCurrentFollowerIndexes(t *testing.T) {
	repo := &memoryFanoutRepo{followerIDs: []int64{10, 11, 12}}
	index := &memoryDeletionIndex{}
	worker := applicationvideo.NewVideoDeletionWorker(repo, nil, index, applicationvideo.WithDeletionBatchSize(2))

	err := worker.HandleVideoDeleted(context.Background(), &applicationvideo.DeletedEvent{
		VideoID:     99,
		AuthorID:    7,
		PublishedAt: time.Date(2026, 5, 15, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("handle video deleted: %v", err)
	}
	if len(index.deletedVideoIDs) != 1 || index.deletedVideoIDs[0] != 99 {
		t.Fatalf("deleted video cache = %#v", index.deletedVideoIDs)
	}
	if got, want := index.inboxUsers, []int64{10, 11, 12}; len(got) != len(want) || got[0] != want[0] || got[2] != want[2] {
		t.Fatalf("removed inbox users = %#v, want %#v", got, want)
	}
	if index.outboxVideoID != 99 || index.timelineBumps != 1 {
		t.Fatalf("unexpected deletion index state: %+v", index)
	}
}

func TestVideoDeletionWorkerReturnsRedisFailureForMQRetry(t *testing.T) {
	wantErr := errors.New("redis unavailable")
	worker := applicationvideo.NewVideoDeletionWorker(&memoryFanoutRepo{}, nil, &memoryDeletionIndex{err: wantErr})

	err := worker.HandleVideoDeleted(context.Background(), &applicationvideo.DeletedEvent{
		VideoID:     99,
		AuthorID:    7,
		PublishedAt: time.Date(2026, 5, 15, 12, 0, 0, 0, time.UTC),
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("handle video deleted = %v, want Redis error", err)
	}
}
