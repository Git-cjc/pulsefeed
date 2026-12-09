package infracache

import (
	"context"
	"encoding/json"
	"fmt"
	domainfeed "github.com/Git-cjc/pulsefeed/internal/domain/feed"
	domaininteraction "github.com/Git-cjc/pulsefeed/internal/domain/interaction"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type actionStatFakeRedis struct {
	mu           sync.Mutex
	hashes       map[string]map[string]string
	values       map[string]string
	afterHGetAll map[string]func()
	evalVersions []int64
}

func newActionStatFakeRedis() *actionStatFakeRedis {
	return &actionStatFakeRedis{
		hashes:       map[string]map[string]string{},
		values:       map[string]string{},
		afterHGetAll: map[string]func(){},
	}
}

func (r *actionStatFakeRedis) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	r.mu.Lock()
	values := cloneActionStatHash(r.hashes[key])
	afterRead := r.afterHGetAll[key]
	delete(r.afterHGetAll, key)
	r.mu.Unlock()
	if values == nil {
		values = map[string]string{}
	}
	if afterRead != nil {
		afterRead()
	}
	return redis.NewMapStringStringResult(values, nil)
}

func (r *actionStatFakeRedis) Get(ctx context.Context, key string) *redis.StringCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, ok := r.values[key]
	if !ok {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(value, nil)
}

func (r *actionStatFakeRedis) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch typed := value.(type) {
	case string:
		r.values[key] = typed
	case []byte:
		r.values[key] = string(typed)
	default:
		content, _ := json.Marshal(typed)
		r.values[key] = string(content)
	}
	return redis.NewStatusResult("OK", nil)
}

func (r *actionStatFakeRedis) HSet(ctx context.Context, key string, values ...any) *redis.IntCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hashes[key] == nil {
		r.hashes[key] = map[string]string{}
	}
	for index := 0; index+1 < len(values); index += 2 {
		field, _ := values[index].(string)
		r.hashes[key][field] = fmt.Sprint(values[index+1])
	}
	return redis.NewIntResult(1, nil)
}

func (r *actionStatFakeRedis) MGet(ctx context.Context, keys ...string) *redis.SliceCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	values := make([]any, 0, len(keys))
	for _, key := range keys {
		if value, ok := r.values[key]; ok {
			values = append(values, value)
			continue
		}
		values = append(values, nil)
	}
	return redis.NewSliceResult(values, nil)
}

func (r *actionStatFakeRedis) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	if len(keys) != 3 || len(args) < 5 {
		return redis.NewCmdResult(nil, fmt.Errorf("unexpected Lua arguments"))
	}
	incoming, err := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
	if err != nil {
		return redis.NewCmdResult(nil, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	current, _ := strconv.ParseInt(r.values[keys[1]], 10, 64)
	baseVersion, _ := strconv.ParseInt(r.hashes[keys[2]]["cache_version"], 10, 64)
	if fmt.Sprint(args[4]) == "1" && baseVersion < current {
		current = -1
		delete(r.values, keys[1])
	}
	_, jsonExists := r.values[keys[0]]
	if incoming > current || (incoming == current && !jsonExists) {
		r.values[keys[0]] = fmt.Sprint(args[0])
		r.values[keys[1]] = fmt.Sprint(args[1])
		r.evalVersions = append(r.evalVersions, incoming)
		return redis.NewCmdResult(int64(1), nil)
	}
	r.evalVersions = append(r.evalVersions, incoming)
	return redis.NewCmdResult(int64(0), nil)
}

func cloneActionStatHash(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	cloned := make(map[string]string, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}

func TestActionStatAggregatesCounterShards(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1001)
	redisClient := newActionStatFakeRedis()
	redisClient.hashes[interactionStatCounterBaseKey(videoID)] = map[string]string{
		"like_count":     "10",
		"comment_count":  "3",
		"favorite_count": "4",
	}
	redisClient.hashes[interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(42))] = map[string]string{
		"like_count":     "1",
		"favorite_count": "1",
	}
	redisClient.hashes[interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(43))] = map[string]string{
		"like_count": "-1",
	}
	redisClient.hashes[interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(44))] = map[string]string{
		"like_count": "1",
	}

	stat, err := actionStat(ctx, redisClient, interactionStatCounterBaseKey(videoID), interactionStatCounterShardKeys(videoID), feedStatKey(videoID), videoID, nil)
	if err != nil {
		t.Fatalf("actionStat: %v", err)
	}
	if stat.LikeCount != 11 || stat.FavoriteCount != 5 || stat.CommentCount != 3 {
		t.Fatalf("unexpected stat: %+v", stat)
	}
}

func TestActionStatFallsBackToInitialStat(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1002)
	redisClient := newActionStatFakeRedis()
	initial := &domaininteraction.VideoStat{
		VideoID:       videoID,
		LikeCount:     7,
		CommentCount:  2,
		FavoriteCount: 1,
	}
	redisClient.hashes[interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(42))] = map[string]string{
		"like_count":     "1",
		"favorite_count": "-1",
	}

	stat, err := actionStat(ctx, redisClient, interactionStatCounterBaseKey(videoID), interactionStatCounterShardKeys(videoID), feedStatKey(videoID), videoID, initial)
	if err != nil {
		t.Fatalf("actionStat: %v", err)
	}
	if stat.LikeCount != 8 || stat.FavoriteCount != 0 || stat.CommentCount != 2 {
		t.Fatalf("unexpected stat: %+v", stat)
	}
}

func TestGetStatsReadsShardedCountersOnJSONMiss(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1003)
	redisClient := newActionStatFakeRedis()
	redisClient.hashes[interactionStatCounterBaseKey(videoID)] = map[string]string{
		"like_count":     "2",
		"comment_count":  "1",
		"favorite_count": "0",
	}
	redisClient.hashes[interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(42))] = map[string]string{
		"like_count":     "1",
		"favorite_count": "1",
	}
	stats, err := getStats(ctx, redisClient, []int64{videoID})
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	stat := stats[videoID]
	if stat == nil || stat.LikeCount != 3 || stat.FavoriteCount != 1 || stat.CommentCount != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if _, ok := redisClient.values[feedStatKey(videoID)]; !ok {
		t.Fatalf("expected sharded stat to be written back to JSON cache")
	}
}

func TestGetStatsRebuildsMissingJSONFromHashAtHashVersion(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1007)
	redisClient := newActionStatFakeRedis()
	redisClient.hashes[interactionStatCounterBaseKey(videoID)] = map[string]string{
		"like_count": "4", "comment_count": "2", "favorite_count": "1", "cache_version": "7",
	}

	stats, err := getStats(ctx, redisClient, []int64{videoID})
	if err != nil {
		t.Fatalf("first getStats: %v", err)
	}
	if got := stats[videoID]; got == nil || got.LikeCount != 4 || got.CommentCount != 2 || got.FavoriteCount != 1 {
		t.Fatalf("unexpected first stat: %+v", got)
	}
	if got := redisClient.values[interactionStatVersionKey(videoID)]; got != "7" {
		t.Fatalf("JSON cache version = %q, want 7", got)
	}

	// JSON expires much sooner than the counter Hash. The same Hash version may
	// safely rebuild the missing JSON without lowering the version watermark.
	delete(redisClient.values, feedStatKey(videoID))
	if _, err := getStats(ctx, redisClient, []int64{videoID}); err != nil {
		t.Fatalf("second getStats: %v", err)
	}
	if _, ok := redisClient.values[feedStatKey(videoID)]; !ok {
		t.Fatal("expected JSON cache to be rebuilt from the still-live Hash")
	}
	if got := redisClient.values[interactionStatVersionKey(videoID)]; got != "7" {
		t.Fatalf("rebuilt JSON version = %q, want 7", got)
	}
}

func TestConditionalStatJSONWriteRejectsLateOlderSnapshot(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1008)
	redisClient := newActionStatFakeRedis()
	newer := &domainfeed.FeedStat{VideoID: videoID, LikeCount: 2}
	older := &domainfeed.FeedStat{VideoID: videoID, LikeCount: 1}

	if err := setActionStatJSONIfNewer(ctx, redisClient, newer, 2, actionStatJSONTTL, false); err != nil {
		t.Fatalf("write newer snapshot: %v", err)
	}
	if err := setActionStatJSONIfNewer(ctx, redisClient, older, 1, actionStatJSONTTL, false); err != nil {
		t.Fatalf("late write of older snapshot: %v", err)
	}

	var got domainfeed.FeedStat
	if err := json.Unmarshal([]byte(redisClient.values[feedStatKey(videoID)]), &got); err != nil {
		t.Fatalf("decode cached JSON: %v", err)
	}
	if got.LikeCount != newer.LikeCount {
		t.Fatalf("late old snapshot overwrote JSON: %+v", got)
	}
	if got := redisClient.values[interactionStatVersionKey(videoID)]; got != "2" {
		t.Fatalf("cache version = %q, want 2", got)
	}
}

func TestGetStatsPairsHashDataWithVersionFromSameBaseRead(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1009)
	redisClient := newActionStatFakeRedis()
	baseKey := interactionStatCounterBaseKey(videoID)
	redisClient.hashes[baseKey] = map[string]string{
		"like_count": "1", "comment_count": "0", "favorite_count": "0", "cache_version": "1",
	}
	redisClient.afterHGetAll[baseKey] = func() {
		redisClient.mu.Lock()
		defer redisClient.mu.Unlock()
		redisClient.hashes[baseKey] = map[string]string{
			"like_count": "2", "comment_count": "0", "favorite_count": "0", "cache_version": "2",
		}
		redisClient.values[feedStatKey(videoID)] = `{"VideoID":1009,"LikeCount":2}`
		redisClient.values[interactionStatVersionKey(videoID)] = "2"
	}

	stats, err := getStats(ctx, redisClient, []int64{videoID})
	if err != nil {
		t.Fatalf("getStats: %v", err)
	}
	if got := stats[videoID]; got == nil || got.LikeCount != 1 {
		t.Fatalf("expected the pre-update Hash snapshot, got %+v", got)
	}
	if len(redisClient.evalVersions) != 1 || redisClient.evalVersions[0] != 1 {
		t.Fatalf("JSON write used versions %v, want snapshot version 1", redisClient.evalVersions)
	}
	var cached domainfeed.FeedStat
	if err := json.Unmarshal([]byte(redisClient.values[feedStatKey(videoID)]), &cached); err != nil {
		t.Fatalf("decode final JSON: %v", err)
	}
	if cached.LikeCount != 2 || redisClient.values[interactionStatVersionKey(videoID)] != strconv.FormatInt(2, 10) {
		t.Fatalf("old snapshot overwrote newer JSON: stat=%+v version=%q", cached, redisClient.values[interactionStatVersionKey(videoID)])
	}
}

func TestSetVideoStatWritesJSONCache(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1005)
	redisClient := newActionStatFakeRedis()

	err := setActionStatJSON(ctx, redisClient, feedStatKey(videoID), videoStatToFeedStat(&domaininteraction.VideoStat{
		VideoID:       videoID,
		LikeCount:     2,
		CommentCount:  3,
		FavoriteCount: 1,
	}))
	if err != nil {
		t.Fatalf("SetVideoStat: %v", err)
	}

	stats, err := getStats(ctx, redisClient, []int64{videoID})
	if err != nil {
		t.Fatalf("getStats: %v", err)
	}
	stat := stats[videoID]
	if stat == nil || stat.LikeCount != 2 || stat.CommentCount != 3 || stat.FavoriteCount != 1 {
		t.Fatalf("unexpected stat: %+v", stat)
	}
}

func TestSetVideoStatRefreshesCommentBaseWithoutOverwritingActionCounts(t *testing.T) {
	ctx := context.Background()
	videoID := int64(1006)
	redisClient := newActionStatFakeRedis()
	redisClient.hashes[interactionStatCounterBaseKey(videoID)] = map[string]string{
		"like_count": "8", "comment_count": "0", "favorite_count": "5",
	}
	redisClient.hashes[interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(42))] = map[string]string{
		"like_count": "1", "favorite_count": "-1",
	}

	if err := setVideoStat(ctx, redisClient, &domaininteraction.VideoStat{VideoID: videoID, LikeCount: 8, CommentCount: 1, FavoriteCount: 5}); err != nil {
		t.Fatalf("set video stat: %v", err)
	}
	if got := redisClient.hashes[interactionStatCounterBaseKey(videoID)]["comment_count"]; got != "1" {
		t.Fatalf("base comment count = %s, want 1", got)
	}
	delete(redisClient.values, feedStatKey(videoID))
	stats, err := getStats(ctx, redisClient, []int64{videoID})
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	stat := stats[videoID]
	if stat == nil || stat.LikeCount != 9 || stat.CommentCount != 1 || stat.FavoriteCount != 4 {
		t.Fatalf("unexpected merged stat: %+v", stat)
	}
}

func TestActionStatBaseInitUsesInitialStat(t *testing.T) {
	videoID := int64(1004)
	initial := &domaininteraction.VideoStat{
		VideoID:       videoID,
		LikeCount:     1,
		CommentCount:  1,
		FavoriteCount: 1,
	}

	stat := actionStatBaseInit(videoID, initial)
	if stat != initial {
		t.Fatalf("unexpected stat: %+v", stat)
	}
}
