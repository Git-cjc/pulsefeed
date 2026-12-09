package test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	domainfeed "github.com/Git-cjc/pulsefeed/internal/domain/feed"
	domaininteraction "github.com/Git-cjc/pulsefeed/internal/domain/interaction"
	infracache "github.com/Git-cjc/pulsefeed/internal/infra/cache"

	"github.com/redis/go-redis/v9"
)

// These tests use a dedicated, unique V2 Redis key and deliberately leave it
// to expire. They exercise the actual ZADD-based big-creator outbox instead
// of a fake cache. Set PULSEFEED_REDIS_INTEGRATION_ADDR to opt in.
func newFanoutRedisCache(t *testing.T) (*infracache.FeedCache, *redis.Client) {
	t.Helper()
	address := os.Getenv("PULSEFEED_REDIS_INTEGRATION_ADDR")
	if address == "" {
		t.Skip("set PULSEFEED_REDIS_INTEGRATION_ADDR to run Redis integration tests")
	}
	client := redis.NewClient(&redis.Options{Addr: address})
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		t.Fatalf("connect V2 Redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return infracache.NewFeedCache(client), client
}

func TestBigCreatorDuplicateDeliveryKeepsOneRedisOutboxMember(t *testing.T) {
	cache, client := newFanoutRedisCache(t)
	stamp := time.Now().UTC().Truncate(time.Nanosecond)
	authorID := stamp.UnixNano()
	videoID := authorID - 1
	event := &applicationvideo.PublishedEvent{VideoID: videoID, AuthorID: authorID, PublishedAt: stamp}
	worker := applicationvideo.NewFanoutWorker(
		&memoryFanoutRepo{followerCount: domainfeed.BigCreatorFollowerThreshold},
		nil,
		cache,
		nil,
	)

	// This models a redelivery after Redis ZADD succeeded but before RabbitMQ
	// received the ACK. A broken implementation that uses a random member or
	// increments the score on each delivery would produce more than one member
	// or a different score below.
	if err := worker.HandleVideoPublished(context.Background(), event); err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	var group sync.WaitGroup
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := worker.HandleVideoPublished(context.Background(), event); err != nil {
				t.Errorf("duplicate delivery: %v", err)
			}
		}()
	}
	group.Wait()

	key := fmt.Sprintf("feed:following:author:v1:%d", authorID)
	entries, err := client.ZRangeWithScores(context.Background(), key, 0, -1).Result()
	if err != nil {
		t.Fatalf("read Redis outbox: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("outbox member count = %d, want 1; entries=%+v", len(entries), entries)
	}
	wantMember := fmt.Sprintf("%d:%d:%s", videoID, authorID, stamp.Format(time.RFC3339Nano))
	if entries[0].Member != wantMember {
		t.Fatalf("outbox member = %q, want %q", entries[0].Member, wantMember)
	}
	wantScore := float64(stamp.Unix()*1000000 + videoID%1000000)
	if entries[0].Score != wantScore {
		t.Fatalf("outbox score = %v, want %v", entries[0].Score, wantScore)
	}
}

func TestVideoStatBaseTTLExpiryAllowsAuthoritativeRebuild(t *testing.T) {
	cache, client := newFanoutRedisCache(t)
	ctx := context.Background()
	videoID := time.Now().UTC().UnixNano()
	baseKey := fmt.Sprintf("video:stat:counter:v1:%d:base", videoID)
	jsonKey := fmt.Sprintf("video:stat:v1:%d", videoID)

	if err := cache.SetVideoStat(ctx, &domaininteraction.VideoStat{
		VideoID: videoID, LikeCount: 1, CommentCount: 2, FavoriteCount: 3,
	}); err != nil {
		t.Fatalf("seed stat cache: %v", err)
	}
	ttl, err := client.TTL(ctx, baseKey).Result()
	if err != nil {
		t.Fatalf("read base TTL: %v", err)
	}
	if ttl < 23*time.Hour || ttl > 24*time.Hour {
		t.Fatalf("base TTL = %s, want approximately 24h", ttl)
	}

	// Make the V2-only key expire now. Removing the short-lived JSON makes the
	// following miss equivalent to the application falling back to MySQL.
	if err := client.Del(ctx, jsonKey).Err(); err != nil {
		t.Fatalf("delete JSON cache: %v", err)
	}
	if err := client.Expire(ctx, baseKey, time.Second).Err(); err != nil {
		t.Fatalf("shorten base TTL: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	stats, err := cache.GetStats(ctx, []int64{videoID})
	if err != nil {
		t.Fatalf("read expired stat cache: %v", err)
	}
	if stats[videoID] != nil {
		t.Fatalf("expired Hash still returned stat: %+v", stats[videoID])
	}

	// This is the same value the Feed service writes after BatchGetFeedStats
	// reads the durable MySQL record on a cache miss.
	authoritative := &domainfeed.FeedStat{VideoID: videoID, LikeCount: 9, CommentCount: 8, FavoriteCount: 7}
	if err := cache.SetStats(ctx, map[int64]*domainfeed.FeedStat{videoID: authoritative}, 15*time.Second); err != nil {
		t.Fatalf("rebuild stat cache from authoritative value: %v", err)
	}
	stats, err = cache.GetStats(ctx, []int64{videoID})
	if err != nil {
		t.Fatalf("read rebuilt stat cache: %v", err)
	}
	if got := stats[videoID]; got == nil || *got != *authoritative {
		t.Fatalf("rebuilt stat = %+v, want %+v", got, authoritative)
	}
}

func TestBigCreatorRedisOutboxKeepsDifferentVideos(t *testing.T) {
	cache, client := newFanoutRedisCache(t)
	stamp := time.Now().UTC().Truncate(time.Nanosecond)
	authorID := stamp.UnixNano()
	worker := applicationvideo.NewFanoutWorker(
		&memoryFanoutRepo{followerCount: domainfeed.BigCreatorFollowerThreshold},
		nil,
		cache,
		nil,
	)
	for _, videoID := range []int64{authorID - 2, authorID - 1} {
		event := &applicationvideo.PublishedEvent{VideoID: videoID, AuthorID: authorID, PublishedAt: stamp}
		if err := worker.HandleVideoPublished(context.Background(), event); err != nil {
			t.Fatalf("deliver video %d: %v", videoID, err)
		}
	}

	key := fmt.Sprintf("feed:following:author:v1:%d", authorID)
	count, err := client.ZCard(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read Redis outbox cardinality: %v", err)
	}
	if count != 2 {
		t.Fatalf("outbox member count = %d, want 2", count)
	}
}

func TestVideoDeletionWorkerRemovesV2RedisArtifactsIdempotently(t *testing.T) {
	cache, client := newFanoutRedisCache(t)
	stamp := time.Now().UTC().Truncate(time.Nanosecond)
	authorID := stamp.UnixNano()
	videoID := authorID - 1
	item := &domainfeed.FeedPageItem{VideoID: videoID, AuthorID: authorID, PublishedAt: stamp}
	for _, userID := range []int64{authorID - 2, authorID - 3} {
		if err := cache.AddInboxItems(context.Background(), authorID, []int64{userID}, item, 1000); err != nil {
			t.Fatalf("seed inbox: %v", err)
		}
	}
	if err := cache.AddAuthorOutboxItem(context.Background(), authorID, item, 500); err != nil {
		t.Fatalf("seed outbox: %v", err)
	}
	keys := []string{
		fmt.Sprintf("video:card:v1:%d", videoID),
		fmt.Sprintf("video:stat:v1:%d", videoID),
		fmt.Sprintf("video:stat:counter:v1:%d:base", videoID),
		fmt.Sprintf("video:stat:counter:v1:%d:shard:00", videoID),
	}
	if err := client.MSet(context.Background(), keys[0], "card", keys[1], "stat", keys[2], "base", keys[3], "shard").Err(); err != nil {
		t.Fatalf("seed video cache: %v", err)
	}

	worker := applicationvideo.NewVideoDeletionWorker(
		&memoryFanoutRepo{followerIDs: []int64{authorID - 3, authorID - 2}}, nil, cache,
	)
	event := &applicationvideo.DeletedEvent{VideoID: videoID, AuthorID: authorID, PublishedAt: stamp}
	if err := worker.HandleVideoDeleted(context.Background(), event); err != nil {
		t.Fatalf("first deletion delivery: %v", err)
	}
	if err := worker.HandleVideoDeleted(context.Background(), event); err != nil {
		t.Fatalf("duplicate deletion delivery: %v", err)
	}

	for _, key := range keys {
		exists, err := client.Exists(context.Background(), key).Result()
		if err != nil || exists != 0 {
			t.Fatalf("cache key %s exists=%d err=%v, want deleted", key, exists, err)
		}
	}
	for _, userID := range []int64{authorID - 2, authorID - 3} {
		count, err := client.ZCard(context.Background(), fmt.Sprintf("feed:following:inbox:v1:%d", userID)).Result()
		if err != nil || count != 0 {
			t.Fatalf("inbox for %d count=%d err=%v, want 0", userID, count, err)
		}
	}
	outboxCount, err := client.ZCard(context.Background(), fmt.Sprintf("feed:following:author:v1:%d", authorID)).Result()
	if err != nil || outboxCount != 0 {
		t.Fatalf("outbox count=%d err=%v, want 0", outboxCount, err)
	}
	version, err := client.Get(context.Background(), "feed:page:timeline:version:v2").Int64()
	if err != nil || version < 1 {
		t.Fatalf("timeline page version=%d err=%v, want positive", version, err)
	}
}
