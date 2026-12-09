package infracache

import (
	"context"
	"encoding/json"
	"fmt"
	applicationfeed "github.com/Git-cjc/pulsefeed/internal/application/feed"
	applicationinteraction "github.com/Git-cjc/pulsefeed/internal/application/interaction"
	domainfeed "github.com/Git-cjc/pulsefeed/internal/domain/feed"
	domaininteraction "github.com/Git-cjc/pulsefeed/internal/domain/interaction"
	inframetrics "github.com/Git-cjc/pulsefeed/internal/infra/metrics"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const hotWindowMinutes = 60
const hotMinuteBucketTTL = 2 * time.Hour
const hotWindowCacheTTL = 2 * time.Minute
const actionStateTTL = 30 * 24 * time.Hour
const actionStatTTL = 24 * time.Hour
const actionStatJSONTTL = 15 * time.Second
const actionStatCounterShardCount = 16
const followingIndexKeyTTL = 30 * 24 * time.Hour
const viewerActionStateCacheTTL = 30 * time.Second

type redisWatchCmdable interface {
	redis.Cmdable
	Pipeline() redis.Pipeliner
	Watch(ctx context.Context, fn func(*redis.Tx) error, keys ...string) error
}

type redisActionStatReader interface {
	HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd
	Get(ctx context.Context, key string) *redis.StringCmd
}

type redisActionStatWriter interface {
	Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd
}

type redisVideoStatWriter interface {
	redisActionStatWriter
	HSet(ctx context.Context, key string, values ...any) *redis.IntCmd
}

const conditionalStatJSONScript = `
local current = tonumber(redis.call('GET', KEYS[2]) or '-1')
local incoming = tonumber(ARGV[2])
local jsonExists = redis.call('EXISTS', KEYS[1])
local baseVersion = tonumber(redis.call('HGET', KEYS[3], 'cache_version') or '-1')
if ARGV[5] == '1' and baseVersion < current then
  current = -1
  redis.call('DEL', KEYS[2])
end
if incoming > current or (incoming == current and jsonExists == 0) then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
  redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[4])
  return 1
end
return 0`

type redisStatCacheClient interface {
	redisActionStatReader
	redisActionStatWriter
	MGet(ctx context.Context, keys ...string) *redis.SliceCmd
}

// FeedCache 使用 Redis 保存 Feed 查询结果。
type FeedCache struct {
	client redisWatchCmdable
}

// NewFeedCache 创建 Feed 结果缓存。
func NewFeedCache(client redisWatchCmdable) *FeedCache {
	return &FeedCache{client: client}
}

// GetPage 读取缓存中的轻量 Feed 页。
func (c *FeedCache) GetPage(ctx context.Context, key string) (*applicationfeed.FeedPage, bool, error) {
	content, err := c.client.Get(ctx, key).Bytes()
	if err == redis.Nil {
		inframetrics.ObserveCacheRead("page", 1, 0, nil)
		return nil, false, nil
	}
	if err != nil {
		inframetrics.ObserveCacheRead("page", 1, 0, err)
		return nil, false, err
	}

	var page applicationfeed.FeedPage
	if err := json.Unmarshal(content, &page); err != nil {
		inframetrics.ObserveCacheRead("page", 1, 0, err)
		return nil, false, err
	}
	inframetrics.ObserveCacheRead("page", 1, 1, nil)
	return &page, true, nil
}

// SetPage 写入轻量 Feed 页，并设置过期时间。
func (c *FeedCache) SetPage(ctx context.Context, key string, page *applicationfeed.FeedPage, ttl time.Duration) error {
	content, err := json.Marshal(page)
	if err != nil {
		inframetrics.ObserveCacheWrite("page", 1, err)
		return err
	}
	err = c.client.Set(ctx, key, content, ttl).Err()
	inframetrics.ObserveCacheWrite("page", 1, err)
	return err
}

// GetFollowingPullAuthorIDs reads the cached big-creator list for a viewer.
// A JSON empty array is a cache hit and avoids a repeated database lookup.
func (c *FeedCache) GetFollowingPullAuthorIDs(ctx context.Context, viewerID int64) ([]int64, bool, error) {
	content, err := c.client.Get(ctx, followingPullAuthorsKey(viewerID)).Bytes()
	if err == redis.Nil {
		inframetrics.ObserveCacheRead("following_pull_authors", 1, 0, nil)
		return nil, false, nil
	}
	if err != nil {
		inframetrics.ObserveCacheRead("following_pull_authors", 1, 0, err)
		return nil, false, err
	}

	var authorIDs []int64
	if err := json.Unmarshal(content, &authorIDs); err != nil {
		inframetrics.ObserveCacheRead("following_pull_authors", 1, 0, err)
		return nil, false, err
	}
	if authorIDs == nil {
		authorIDs = []int64{}
	}
	inframetrics.ObserveCacheRead("following_pull_authors", 1, 1, nil)
	return authorIDs, true, nil
}

// SetFollowingPullAuthorIDs stores a viewer's big-creator list with a short TTL.
func (c *FeedCache) SetFollowingPullAuthorIDs(ctx context.Context, viewerID int64, authorIDs []int64, ttl time.Duration) error {
	if authorIDs == nil {
		authorIDs = []int64{}
	}
	content, err := json.Marshal(authorIDs)
	if err != nil {
		inframetrics.ObserveCacheWrite("following_pull_authors", 1, err)
		return err
	}
	err = c.client.Set(ctx, followingPullAuthorsKey(viewerID), content, ttl).Err()
	inframetrics.ObserveCacheWrite("following_pull_authors", 1, err)
	return err
}

// DeleteFollowingPullAuthorIDs removes a viewer's cached big-creator list after
// a follow relation changes. Callers treat Redis failures as best-effort.
func (c *FeedCache) DeleteFollowingPullAuthorIDs(ctx context.Context, viewerID int64) error {
	err := c.client.Del(ctx, followingPullAuthorsKey(viewerID)).Err()
	inframetrics.ObserveCacheWrite("following_pull_authors", 1, err)
	return err
}

// GetViewerActionStates reads like/favorite fields for a Feed page in one
// Redis pipeline. Missing fields are intentionally reported as unknown so the
// application can fall back to MySQL instead of treating a cache miss as false.
func (c *FeedCache) GetViewerActionStates(ctx context.Context, viewerID int64, videoIDs []int64) (map[int64]applicationfeed.ViewerActionStateCacheEntry, error) {
	states := make(map[int64]applicationfeed.ViewerActionStateCacheEntry, len(videoIDs))
	if len(videoIDs) == 0 {
		return states, nil
	}

	pipe := c.client.Pipeline()
	commands := make([]*redis.MapStringStringCmd, 0, len(videoIDs))
	for _, videoID := range videoIDs {
		commands = append(commands, pipe.HGetAll(ctx, viewerActionStateKey(viewerID, videoID)))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		inframetrics.ObserveCacheRead("viewer_action_state", len(videoIDs), 0, err)
		return nil, err
	}

	hits := 0
	for index, command := range commands {
		values, err := command.Result()
		if err != nil {
			inframetrics.ObserveCacheRead("viewer_action_state", len(videoIDs), hits, err)
			return nil, err
		}
		entry := applicationfeed.ViewerActionStateCacheEntry{}
		if value, ok := values["like"]; ok {
			liked, err := strconv.ParseBool(value)
			if err == nil {
				entry.Liked = liked
				entry.LikeKnown = true
			}
		}
		if value, ok := values["favorite"]; ok {
			favorited, err := strconv.ParseBool(value)
			if err == nil {
				entry.Favorited = favorited
				entry.FavoriteKnown = true
			}
		}
		if entry.LikeKnown && entry.FavoriteKnown {
			hits++
		}
		states[videoIDs[index]] = entry
	}
	inframetrics.ObserveCacheRead("viewer_action_state", len(videoIDs), hits, nil)
	return states, nil
}

// SetViewerActionStatesIfAbsent caches database fallback values without
// overwriting fields written by a newer asynchronous action request.
func (c *FeedCache) SetViewerActionStatesIfAbsent(ctx context.Context, viewerID int64, states map[int64]*domainfeed.ViewerActionState, ttl time.Duration) error {
	if len(states) == 0 {
		return nil
	}
	pipe := c.client.Pipeline()
	count := 0
	for videoID, state := range states {
		if state == nil || videoID <= 0 {
			continue
		}
		key := viewerActionStateKey(viewerID, videoID)
		pipe.HSetNX(ctx, key, "like", strconv.FormatBool(state.Liked))
		pipe.HSetNX(ctx, key, "favorite", strconv.FormatBool(state.Favorited))
		pipe.Expire(ctx, key, ttl)
		count++
	}
	if count == 0 {
		return nil
	}
	_, err := pipe.Exec(ctx)
	inframetrics.ObserveCacheWrite("viewer_action_state", count, err)
	return err
}

// GetCards 批量读取视频卡片缓存。
func (c *FeedCache) GetCards(ctx context.Context, videoIDs []int64) (map[int64]*domainfeed.FeedCard, error) {
	cards := map[int64]*domainfeed.FeedCard{}
	if len(videoIDs) == 0 {
		return cards, nil
	}

	values, err := c.client.MGet(ctx, cacheKeys(videoIDs, feedCardKey)...).Result()
	if err != nil {
		inframetrics.ObserveCacheRead("card", len(videoIDs), 0, err)
		return nil, err
	}
	for index, value := range values {
		content, ok := cacheValueBytes(value)
		if !ok {
			continue
		}
		var card domainfeed.FeedCard
		if err := json.Unmarshal(content, &card); err != nil {
			continue
		}
		if card.VideoID <= 0 {
			card.VideoID = videoIDs[index]
		}
		cards[card.VideoID] = &card
	}
	inframetrics.ObserveCacheRead("card", len(videoIDs), len(cards), nil)
	return cards, nil
}

// SetCards 批量写入视频卡片缓存。
func (c *FeedCache) SetCards(ctx context.Context, cards map[int64]*domainfeed.FeedCard, ttl time.Duration) error {
	pipe := c.client.Pipeline()
	queued := false

	for _, card := range cards {
		if card == nil || card.VideoID <= 0 {
			continue
		}
		content, err := json.Marshal(card)
		if err != nil {
			return err
		}
		pipe.Set(ctx, feedCardKey(card.VideoID), content, ttl)
		queued = true
	}
	if !queued {
		return nil
	}
	_, err := pipe.Exec(ctx)
	inframetrics.ObserveCacheWrite("card", len(cards), err)
	return err
}

// GetStats 批量读取视频计数缓存。
func (c *FeedCache) GetStats(ctx context.Context, videoIDs []int64) (map[int64]*domainfeed.FeedStat, error) {
	return getStats(ctx, c.client, videoIDs)
}

func getStats(ctx context.Context, client redisStatCacheClient, videoIDs []int64) (map[int64]*domainfeed.FeedStat, error) {
	stats := map[int64]*domainfeed.FeedStat{}
	if len(videoIDs) == 0 {
		return stats, nil
	}

	values, err := client.MGet(ctx, cacheKeys(videoIDs, feedStatKey)...).Result()
	if err != nil {
		inframetrics.ObserveCacheRead("stat", len(videoIDs), 0, err)
		return nil, err
	}
	for index, value := range values {
		content, ok := cacheValueBytes(value)
		if !ok {
			continue
		}
		var stat domainfeed.FeedStat
		if err := json.Unmarshal(content, &stat); err != nil {
			continue
		}
		if stat.VideoID <= 0 {
			stat.VideoID = videoIDs[index]
		}
		stats[stat.VideoID] = &stat
	}
	for _, videoID := range videoIDs {
		if stats[videoID] != nil {
			continue
		}
		stat, version, ok, err := actionStatFromCache(ctx, client, videoID)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		stats[videoID] = stat
		_ = setActionStatJSONIfNewer(ctx, client, stat, version, actionStatJSONTTL, false)
	}
	inframetrics.ObserveCacheRead("stat", len(videoIDs), len(stats), nil)
	return stats, nil
}

// SetStats 批量写入视频计数缓存。
func (c *FeedCache) SetStats(ctx context.Context, stats map[int64]*domainfeed.FeedStat, ttl time.Duration) error {
	for _, stat := range stats {
		if stat == nil || stat.VideoID <= 0 {
			continue
		}
		version, err := actionStatVersion(ctx, c.client, stat.VideoID)
		if err != nil {
			return err
		}
		if err := setActionStatJSONIfNewer(ctx, c.client, stat, version, ttl, true); err != nil {
			return err
		}
	}
	inframetrics.ObserveCacheWrite("stat", len(stats), nil)
	return nil
}

// SetVideoStat 写入单个视频的计数缓存，用于评论写入后刷新 Feed 展示。
func (c *FeedCache) SetVideoStat(ctx context.Context, stat *domaininteraction.VideoStat) error {
	if stat == nil || stat.VideoID <= 0 {
		return nil
	}
	baseKey := interactionStatCounterBaseKey(stat.VideoID)
	pipe := c.client.Pipeline()
	pipe.HSet(ctx, baseKey, "comment_count", strconv.Itoa(stat.CommentCount))
	version := pipe.HIncrBy(ctx, baseKey, "cache_version", 1)
	pipe.Expire(ctx, baseKey, actionStatTTL)
	_, err := pipe.Exec(ctx)
	if err == nil {
		err = c.setStatJSONIfNewer(ctx, videoStatToFeedStat(stat), version.Val(), actionStatJSONTTL)
	}
	inframetrics.ObserveCacheWrite("stat", 1, err)
	return err
}

func (c *FeedCache) setStatJSONIfNewer(ctx context.Context, stat *domainfeed.FeedStat, version int64, ttl time.Duration) error {
	return setActionStatJSONIfNewer(ctx, c.client, stat, version, ttl, false)
}

func setActionStatJSONIfNewer(ctx context.Context, client redisActionStatWriter, stat *domainfeed.FeedStat, version int64, ttl time.Duration, resetOrphanedVersion bool) error {
	if stat == nil || stat.VideoID <= 0 {
		return nil
	}
	content, err := json.Marshal(stat)
	if err != nil {
		return err
	}
	if ttl <= 0 {
		ttl = actionStatJSONTTL
	}
	reset := 0
	if resetOrphanedVersion {
		reset = 1
	}
	return client.Eval(ctx, conditionalStatJSONScript, []string{feedStatKey(stat.VideoID), interactionStatVersionKey(stat.VideoID), interactionStatCounterBaseKey(stat.VideoID)}, string(content), version, int(ttl.Seconds()), int(actionStatTTL.Seconds()), reset).Err()
}

func setVideoStat(ctx context.Context, client redisVideoStatWriter, stat *domaininteraction.VideoStat) error {
	if stat == nil || stat.VideoID <= 0 {
		return nil
	}
	if err := client.HSet(ctx, interactionStatCounterBaseKey(stat.VideoID), "comment_count", strconv.Itoa(stat.CommentCount)).Err(); err != nil {
		return err
	}
	return setActionStatJSON(ctx, client, feedStatKey(stat.VideoID), videoStatToFeedStat(stat))
}

func videoStatToFeedStat(stat *domaininteraction.VideoStat) *domainfeed.FeedStat {
	if stat == nil {
		return nil
	}
	return &domainfeed.FeedStat{
		VideoID:       stat.VideoID,
		LikeCount:     stat.LikeCount,
		CommentCount:  stat.CommentCount,
		FavoriteCount: stat.FavoriteCount,
	}
}

func (c *FeedCache) AddInboxItems(ctx context.Context, authorID int64, userIDs []int64, item *domainfeed.FeedPageItem, maxLen int64) error {
	if authorID <= 0 || item == nil || item.VideoID <= 0 || item.PublishedAt.IsZero() || len(userIDs) == 0 {
		return nil
	}
	if maxLen <= 0 {
		maxLen = 1000
	}
	pipe := c.client.Pipeline()
	score := followingIndexScore(item.PublishedAt, item.VideoID)
	member := followingIndexMember(item.VideoID, authorID, item.PublishedAt)
	for _, userID := range userIDs {
		if userID <= 0 {
			continue
		}
		key := followingInboxKey(userID)
		pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: member})
		pipe.ZRemRangeByRank(ctx, key, 0, -maxLen-1)
		pipe.Expire(ctx, key, followingIndexKeyTTL)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (c *FeedCache) AddAuthorOutboxItem(ctx context.Context, authorID int64, item *domainfeed.FeedPageItem, maxLen int64) error {
	if authorID <= 0 || item == nil || item.VideoID <= 0 || item.PublishedAt.IsZero() {
		return nil
	}
	if maxLen <= 0 {
		maxLen = 500
	}
	key := followingAuthorOutboxKey(authorID)
	score := followingIndexScore(item.PublishedAt, item.VideoID)
	member := followingIndexMember(item.VideoID, authorID, item.PublishedAt)
	pipe := c.client.Pipeline()
	pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: member})
	pipe.ZRemRangeByRank(ctx, key, 0, -maxLen-1)
	pipe.Expire(ctx, key, followingIndexKeyTTL)
	_, err := pipe.Exec(ctx)
	return err
}

// DeleteVideoCache removes every video-scoped cache key. DEL is intentionally
// idempotent so a RabbitMQ redelivery can safely repeat cleanup.
func (c *FeedCache) DeleteVideoCache(ctx context.Context, videoID int64) error {
	if videoID <= 0 {
		return nil
	}
	keys := []string{feedCardKey(videoID), feedStatKey(videoID), interactionStatVersionKey(videoID), interactionStatCounterBaseKey(videoID)}
	keys = append(keys, interactionStatCounterShardKeys(videoID)...)
	return c.client.Del(ctx, keys...).Err()
}

func (c *FeedCache) RemoveInboxItems(ctx context.Context, authorID int64, userIDs []int64, item *domainfeed.FeedPageItem) error {
	if authorID <= 0 || item == nil || item.VideoID <= 0 || item.PublishedAt.IsZero() || len(userIDs) == 0 {
		return nil
	}
	member := followingIndexMember(item.VideoID, authorID, item.PublishedAt)
	pipe := c.client.Pipeline()
	for _, userID := range userIDs {
		if userID > 0 {
			pipe.ZRem(ctx, followingInboxKey(userID), member)
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (c *FeedCache) RemoveAuthorOutboxItem(ctx context.Context, authorID int64, item *domainfeed.FeedPageItem) error {
	if authorID <= 0 || item == nil || item.VideoID <= 0 || item.PublishedAt.IsZero() {
		return nil
	}
	return c.client.ZRem(ctx, followingAuthorOutboxKey(authorID), followingIndexMember(item.VideoID, authorID, item.PublishedAt)).Err()
}

// BumpTimelinePageVersion makes every previously generated Timeline page key
// unreachable without scanning Redis or touching V1 keys.
func (c *FeedCache) BumpTimelinePageVersion(ctx context.Context) error {
	return c.client.Incr(ctx, timelinePageVersionKey()).Err()
}

func (c *FeedCache) TimelinePageVersion(ctx context.Context) (int64, error) {
	value, err := c.client.Get(ctx, timelinePageVersionKey()).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return value, err
}

func (c *FeedCache) ListFollowingIndexPage(ctx context.Context, viewerID int64, authorIDs []int64, cursor *domainfeed.TimelineCursor, limit int) ([]*domainfeed.FeedPageItem, bool, error) {
	if viewerID <= 0 || limit <= 0 {
		return []*domainfeed.FeedPageItem{}, false, nil
	}
	keys := []string{followingInboxKey(viewerID)}
	for _, authorID := range authorIDs {
		if authorID > 0 {
			keys = append(keys, followingAuthorOutboxKey(authorID))
		}
	}

	pipe := c.client.Pipeline()
	cardinalityCommands := make([]*redis.IntCmd, 0, len(keys))
	rangeCommands := make([]*redis.StringSliceCmd, 0, len(keys))
	minScore := "-inf"
	maxScore := "+inf"
	if cursor != nil {
		maxScore = fmt.Sprintf("(%f", followingIndexScore(cursor.PublishedAt, cursor.VideoID))
	}
	for _, key := range keys {
		cardinalityCommands = append(cardinalityCommands, pipe.ZCard(ctx, key))
		rangeCommands = append(rangeCommands, pipe.ZRevRangeByScore(ctx, key, &redis.ZRangeBy{
			Min:   minScore,
			Max:   maxScore,
			Count: int64(limit),
		}))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, false, err
	}

	hasIndex := false
	for _, cmd := range cardinalityCommands {
		count, err := cmd.Result()
		if err != nil && err != redis.Nil {
			return nil, false, err
		}
		if count > 0 {
			hasIndex = true
			break
		}
	}
	if !hasIndex {
		return nil, false, nil
	}

	seen := map[int64]struct{}{}
	items := make([]*domainfeed.FeedPageItem, 0, limit*len(rangeCommands))
	for commandIndex, cmd := range rangeCommands {
		members, err := cmd.Result()
		if err != nil && err != redis.Nil {
			return nil, false, err
		}
		for _, member := range members {
			item, ok := feedPageItemFromFollowingMember(member)
			if !ok {
				continue
			}
			if commandIndex > 0 && item.AuthorID > 0 {
				allowedAuthors := int64Set(authorIDs)
				if _, followed := allowedAuthors[item.AuthorID]; !followed {
					continue
				}
			}
			if _, exists := seen[item.VideoID]; exists {
				continue
			}
			seen[item.VideoID] = struct{}{}
			items = append(items, item)
		}
	}
	sortFeedPageItemsByTimeline(items)
	if len(items) > limit {
		items = items[:limit]
	}
	return items, true, nil
}

// AddHotScore 把一次互动热度写入 1 分钟粒度的热榜桶。
func (c *FeedCache) AddHotScore(ctx context.Context, videoID int64, scoreDelta int, at time.Time) error {
	if videoID <= 0 || scoreDelta == 0 {
		return nil
	}

	key := hotMinuteKey(at)
	if err := c.client.ZIncrBy(ctx, key, float64(scoreDelta), hotRankMember(videoID)).Err(); err != nil {
		return err
	}
	return c.client.Expire(ctx, key, hotMinuteBucketTTL).Err()
}

// ListHotWindowPage 合并最近 60 个分钟桶，返回一小时滑动窗口内的热榜页。
func (c *FeedCache) ListHotWindowPage(ctx context.Context, windowEnd time.Time, offset int, limit int) ([]*domainfeed.FeedPageItem, error) {
	items := []*domainfeed.FeedPageItem{}
	if limit <= 0 {
		return items, nil
	}
	if offset < 0 {
		offset = 0
	}

	windowEnd = windowEnd.UTC().Truncate(time.Minute)
	windowKey := hotWindowKey(windowEnd)
	exists, err := c.client.Exists(ctx, windowKey).Result()
	if err != nil {
		return nil, err
	}
	if exists == 0 {
		if err := c.rebuildHotWindow(ctx, windowKey, windowEnd); err != nil {
			return nil, err
		}
	}

	return c.listHotWindowPage(ctx, windowKey, offset, limit)
}

func (c *FeedCache) rebuildHotWindow(ctx context.Context, windowKey string, windowEnd time.Time) error {
	if _, err := c.client.ZUnionStore(ctx, windowKey, &redis.ZStore{
		Keys:      hotWindowMinuteKeys(windowEnd),
		Aggregate: "SUM",
	}).Result(); err != nil {
		return err
	}

	pipe := c.client.Pipeline()
	pipe.ZRemRangeByScore(ctx, windowKey, "-inf", "0")
	pipe.Expire(ctx, windowKey, hotWindowCacheTTL)
	_, err := pipe.Exec(ctx)
	return err
}

func (c *FeedCache) listHotWindowPage(ctx context.Context, windowKey string, offset int, limit int) ([]*domainfeed.FeedPageItem, error) {
	items := []*domainfeed.FeedPageItem{}
	values, err := c.client.ZRevRangeWithScores(ctx, windowKey, int64(offset), int64(offset+limit-1)).Result()
	if err != nil {
		return nil, err
	}
	for _, value := range values {
		member, ok := value.Member.(string)
		if !ok {
			continue
		}
		videoID, ok := hotRankVideoID(member)
		if !ok {
			continue
		}
		items = append(items, &domainfeed.FeedPageItem{
			VideoID:  videoID,
			HotScore: int(value.Score),
		})
	}
	return items, nil
}

// SetActionState 写入 Redis 行为状态和实时计数，供点赞收藏接口快速返回。
func (c *FeedCache) SetActionState(ctx context.Context, userID int64, videoID int64, actionType string, active bool, idempotencyKey string, initialStat *domaininteraction.VideoStat) (*applicationinteraction.ActionStateResult, error) {
	actionType, err := domaininteraction.NormalizeActionType(actionType)
	if err != nil {
		return nil, err
	}
	idempotencyKey = strings.TrimSpace(idempotencyKey)

	actionKey := interactionActionKey(userID, videoID, actionType)
	counterBaseKey := interactionStatCounterBaseKey(videoID)
	counterShardKey := interactionStatCounterShardKey(videoID, interactionStatCounterShardIndex(userID))
	jsonKey := feedStatKey(videoID)
	targetStatus := domaininteraction.ActionStatusCanceled
	if active {
		targetStatus = domaininteraction.ActionStatusActive
	}

	var result *applicationinteraction.ActionStateResult
	var cachedVersion int64
	err = c.client.Watch(ctx, func(tx *redis.Tx) error {
		values, err := tx.HGetAll(ctx, actionKey).Result()
		if err != nil {
			return err
		}
		storedStatus, _ := strconv.Atoi(values["status"])
		storedIDKey := values["idempotency_key"]
		effectiveActive := active
		effectiveStatus := targetStatus
		delta := 0
		if storedIDKey == idempotencyKey && idempotencyKey != "" {
			effectiveActive = storedStatus == domaininteraction.ActionStatusActive
			effectiveStatus = storedStatus
			delta = 0
		} else {
			if storedStatus == 0 {
				if active {
					delta = 1
				}
			} else if storedStatus != targetStatus {
				if active {
					delta = 1
				} else {
					delta = -1
				}
			}
		}

		baseStat := actionStatBaseInit(videoID, initialStat)

		var versionCmd *redis.IntCmd
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.HSet(ctx, actionKey, map[string]any{
				"status":          effectiveStatus,
				"idempotency_key": idempotencyKey,
				"updated_at":      time.Now().UTC().Format(time.RFC3339Nano),
			})
			pipe.Expire(ctx, actionKey, actionStateTTL)
			viewerStateKey := viewerActionStateKey(userID, videoID)
			pipe.HSet(ctx, viewerStateKey, viewerActionStateField(actionType), strconv.FormatBool(effectiveActive))
			pipe.Expire(ctx, viewerStateKey, viewerActionStateCacheTTL)
			queueActionStatBaseInit(ctx, pipe, counterBaseKey, baseStat)
			pipe.Expire(ctx, counterBaseKey, actionStatTTL)
			if delta != 0 {
				pipe.HIncrBy(ctx, counterShardKey, interactionStatField(actionType), int64(delta))
				versionCmd = pipe.HIncrBy(ctx, counterBaseKey, "cache_version", 1)
			}
			pipe.Expire(ctx, counterShardKey, actionStatTTL)
			return nil
		})
		if err != nil {
			return err
		}
		if versionCmd != nil {
			cachedVersion, _ = versionCmd.Result()
		}

		result = &applicationinteraction.ActionStateResult{
			VideoID:        videoID,
			ActionType:     actionType,
			Active:         effectiveActive,
			Delta:          delta,
			IdempotencyKey: idempotencyKey,
		}
		return nil
	}, actionKey)
	if err != nil {
		return nil, err
	}

	stat, err := actionStat(ctx, c.client, counterBaseKey, interactionStatCounterShardKeys(videoID), jsonKey, videoID, initialStat)
	if err != nil {
		return nil, err
	}
	result.LikeCount = stat.LikeCount
	result.FavoriteCount = stat.FavoriteCount
	_ = c.setStatJSONIfNewer(ctx, stat, cachedVersion, actionStatJSONTTL)
	return result, nil
}

func actionStat(ctx context.Context, client redisActionStatReader, counterBaseKey string, counterShardKeys []string, jsonKey string, videoID int64, initialStat *domaininteraction.VideoStat) (*domainfeed.FeedStat, error) {
	stat, _, _, err := actionStatWithPresence(ctx, client, counterBaseKey, counterShardKeys, jsonKey, videoID, initialStat)
	if err != nil {
		return nil, err
	}
	if stat == nil {
		return &domainfeed.FeedStat{VideoID: videoID}, nil
	}
	return stat, nil
}

func actionStatFromCache(ctx context.Context, client redisActionStatReader, videoID int64) (*domainfeed.FeedStat, int64, bool, error) {
	return actionStatWithPresence(ctx, client, interactionStatCounterBaseKey(videoID), interactionStatCounterShardKeys(videoID), feedStatKey(videoID), videoID, nil)
}

func actionStatWithPresence(ctx context.Context, client redisActionStatReader, counterBaseKey string, counterShardKeys []string, jsonKey string, videoID int64, initialStat *domaininteraction.VideoStat) (*domainfeed.FeedStat, int64, bool, error) {
	watcher, ok := client.(redisWatchCmdable)
	if !ok {
		return actionStatWithPresenceWithoutWatch(ctx, client, counterBaseKey, counterShardKeys, jsonKey, videoID, initialStat)
	}

	keys := make([]string, 0, len(counterShardKeys)+2)
	keys = append(keys, counterBaseKey, jsonKey)
	keys = append(keys, counterShardKeys...)
	for attempt := 0; attempt < 3; attempt++ {
		var stat *domainfeed.FeedStat
		var version int64
		var found bool
		err := watcher.Watch(ctx, func(tx *redis.Tx) error {
			var err error
			stat, version, found, err = actionStatWithPresenceWithoutWatch(ctx, tx, counterBaseKey, counterShardKeys, jsonKey, videoID, initialStat)
			if err != nil {
				return err
			}
			_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.Ping(ctx)
				return nil
			})
			return err
		}, keys...)
		if err == nil {
			return stat, version, found, nil
		}
		if err != redis.TxFailedErr {
			return nil, 0, false, err
		}
	}
	return nil, 0, false, fmt.Errorf("read action stats consistently after retries")
}

func actionStatWithPresenceWithoutWatch(ctx context.Context, client redisActionStatReader, counterBaseKey string, counterShardKeys []string, jsonKey string, videoID int64, initialStat *domaininteraction.VideoStat) (*domainfeed.FeedStat, int64, bool, error) {
	stat := &domainfeed.FeedStat{VideoID: videoID}
	version := int64(0)
	found := false
	values, err := client.HGetAll(ctx, counterBaseKey).Result()
	if err != nil {
		return nil, 0, false, err
	}
	if len(values) > 0 {
		applyActionStatFields(stat, values)
		version = actionStatFieldInt64(values, "cache_version")
		found = true
	} else {
		fallbackStat, ok, err := actionStatFallback(ctx, client, jsonKey, videoID, initialStat)
		if err != nil {
			return nil, 0, false, err
		}
		if ok {
			stat = fallbackStat
			found = true
		}
	}
	shardFound, err := applyActionStatShardDeltas(ctx, client, stat, counterShardKeys)
	if err != nil {
		return nil, 0, false, err
	}
	found = found || shardFound
	if !found {
		return nil, 0, false, nil
	}
	return stat, version, true, nil
}

func actionStatVersion(ctx context.Context, client redisActionStatReader, videoID int64) (int64, error) {
	values, err := client.HGetAll(ctx, interactionStatCounterBaseKey(videoID)).Result()
	if err != nil {
		return 0, err
	}
	return actionStatFieldInt64(values, "cache_version"), nil
}

func actionStatFallback(ctx context.Context, client redisActionStatReader, jsonKey string, videoID int64, initialStat *domaininteraction.VideoStat) (*domainfeed.FeedStat, bool, error) {
	stat := &domainfeed.FeedStat{VideoID: videoID}
	content, err := client.Get(ctx, jsonKey).Bytes()
	if err == redis.Nil {
		if initialStat != nil {
			stat.LikeCount = initialStat.LikeCount
			stat.CommentCount = initialStat.CommentCount
			stat.FavoriteCount = initialStat.FavoriteCount
			return stat, true, nil
		}
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if err := json.Unmarshal(content, stat); err != nil {
		return nil, false, nil
	}
	if stat.VideoID <= 0 {
		stat.VideoID = videoID
	}
	return stat, true, nil
}

func actionStatBaseInit(videoID int64, initialStat *domaininteraction.VideoStat) *domaininteraction.VideoStat {
	if initialStat != nil {
		return initialStat
	}
	return &domaininteraction.VideoStat{VideoID: videoID}
}

func queueActionStatBaseInit(ctx context.Context, pipe redis.Pipeliner, counterBaseKey string, initialStat *domaininteraction.VideoStat) {
	stat := &domaininteraction.VideoStat{}
	if initialStat != nil {
		stat = initialStat
	}
	pipe.HSetNX(ctx, counterBaseKey, "like_count", stat.LikeCount)
	pipe.HSetNX(ctx, counterBaseKey, "comment_count", stat.CommentCount)
	pipe.HSetNX(ctx, counterBaseKey, "favorite_count", stat.FavoriteCount)
}

func setActionStatJSON(ctx context.Context, client redisActionStatWriter, jsonKey string, stat *domainfeed.FeedStat) error {
	content, err := json.Marshal(stat)
	if err != nil {
		return err
	}
	return client.Set(ctx, jsonKey, content, actionStatJSONTTL).Err()
}

func applyActionStatShardDeltas(ctx context.Context, client redisActionStatReader, stat *domainfeed.FeedStat, shardKeys []string) (bool, error) {
	if stat == nil || len(shardKeys) == 0 {
		return false, nil
	}

	shardValues, err := loadActionStatShardValues(ctx, client, shardKeys)
	if err != nil {
		return false, err
	}
	found := false
	likeDelta := 0
	favoriteDelta := 0
	for _, values := range shardValues {
		if len(values) > 0 {
			found = true
		}
		likeDelta += actionStatFieldInt(values, "like_count")
		favoriteDelta += actionStatFieldInt(values, "favorite_count")
	}
	stat.LikeCount = clampRedisCount(stat.LikeCount + likeDelta)
	stat.FavoriteCount = clampRedisCount(stat.FavoriteCount + favoriteDelta)
	return found, nil
}

func loadActionStatShardValues(ctx context.Context, client redisActionStatReader, shardKeys []string) ([]map[string]string, error) {
	type pipelineProvider interface {
		Pipeline() redis.Pipeliner
	}

	if provider, ok := client.(pipelineProvider); ok {
		pipe := provider.Pipeline()
		cmds := make([]*redis.MapStringStringCmd, 0, len(shardKeys))
		for _, key := range shardKeys {
			cmds = append(cmds, pipe.HGetAll(ctx, key))
		}
		if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
			return nil, err
		}
		values := make([]map[string]string, 0, len(cmds))
		for _, cmd := range cmds {
			value, err := cmd.Result()
			if err != nil && err != redis.Nil {
				return nil, err
			}
			values = append(values, value)
		}
		return values, nil
	}

	values := make([]map[string]string, 0, len(shardKeys))
	for _, key := range shardKeys {
		value, err := client.HGetAll(ctx, key).Result()
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

func applyActionStatFields(stat *domainfeed.FeedStat, values map[string]string) {
	if stat == nil {
		return
	}
	stat.LikeCount = actionStatFieldInt(values, "like_count")
	stat.CommentCount = actionStatFieldInt(values, "comment_count")
	stat.FavoriteCount = actionStatFieldInt(values, "favorite_count")
}

func actionStatFieldInt(values map[string]string, field string) int {
	value, _ := strconv.Atoi(values[field])
	return value
}

func actionStatFieldInt64(values map[string]string, field string) int64 {
	value, _ := strconv.ParseInt(values[field], 10, 64)
	return value
}

func cacheKeys(videoIDs []int64, build func(int64) string) []string {
	keys := make([]string, 0, len(videoIDs))
	for _, videoID := range videoIDs {
		keys = append(keys, build(videoID))
	}
	return keys
}

func feedCardKey(videoID int64) string {
	return fmt.Sprintf("video:card:v1:%d", videoID)
}

func feedStatKey(videoID int64) string {
	return fmt.Sprintf("video:stat:v1:%d", videoID)
}

func timelinePageVersionKey() string {
	return "feed:page:timeline:version:v2"
}

func followingInboxKey(userID int64) string {
	return fmt.Sprintf("feed:following:inbox:v1:%d", userID)
}

func followingAuthorOutboxKey(authorID int64) string {
	return fmt.Sprintf("feed:following:author:v1:%d", authorID)
}

func followingPullAuthorsKey(viewerID int64) string {
	return fmt.Sprintf("feed:following:pull-authors:v1:%d", viewerID)
}

func viewerActionStateKey(viewerID int64, videoID int64) string {
	return fmt.Sprintf("feed:viewer-action:v1:%d:%d", viewerID, videoID)
}

func viewerActionStateField(actionType string) string {
	if actionType == domaininteraction.ActionTypeFavorite {
		return "favorite"
	}
	return "like"
}

func followingIndexScore(publishedAt time.Time, videoID int64) float64 {
	return float64(publishedAt.UTC().Unix()*1000000 + videoID%1000000)
}

func followingIndexMember(videoID int64, authorID int64, publishedAt time.Time) string {
	return fmt.Sprintf("%d:%d:%s", videoID, authorID, publishedAt.UTC().Format(time.RFC3339Nano))
}

func feedPageItemFromFollowingMember(member string) (*domainfeed.FeedPageItem, bool) {
	parts := strings.SplitN(member, ":", 3)
	if len(parts) != 2 && len(parts) != 3 {
		return nil, false
	}
	videoID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || videoID <= 0 {
		return nil, false
	}
	authorID := int64(0)
	publishedAtIndex := 1
	if len(parts) == 3 {
		authorID, _ = strconv.ParseInt(parts[1], 10, 64)
		publishedAtIndex = 2
	}
	publishedAt, err := time.Parse(time.RFC3339Nano, parts[publishedAtIndex])
	if err != nil || publishedAt.IsZero() {
		return nil, false
	}
	return &domainfeed.FeedPageItem{
		VideoID:     videoID,
		AuthorID:    authorID,
		PublishedAt: publishedAt,
	}, true
}

func int64Set(values []int64) map[int64]struct{} {
	set := map[int64]struct{}{}
	for _, value := range values {
		set[value] = struct{}{}
	}
	return set
}

func sortFeedPageItemsByTimeline(items []*domainfeed.FeedPageItem) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].PublishedAt.Equal(items[j].PublishedAt) {
			return items[i].VideoID > items[j].VideoID
		}
		return items[i].PublishedAt.After(items[j].PublishedAt)
	})
}

func interactionActionKey(userID int64, videoID int64, actionType string) string {
	return fmt.Sprintf("interaction:action:v1:%d:%d:%s", userID, videoID, strings.ToLower(actionType))
}

func interactionStatCounterKey(videoID int64) string {
	return fmt.Sprintf("video:stat:counter:v1:%d", videoID)
}

func interactionStatCounterBaseKey(videoID int64) string {
	return fmt.Sprintf("%s:base", interactionStatCounterKey(videoID))
}

func interactionStatVersionKey(videoID int64) string {
	return fmt.Sprintf("video:stat:version:v1:%d", videoID)
}

func interactionStatCounterShardKey(videoID int64, shard int) string {
	return fmt.Sprintf("%s:shard:%02d", interactionStatCounterKey(videoID), shard)
}

func interactionStatCounterShardKeys(videoID int64) []string {
	keys := make([]string, 0, actionStatCounterShardCount)
	for shard := 0; shard < actionStatCounterShardCount; shard++ {
		keys = append(keys, interactionStatCounterShardKey(videoID, shard))
	}
	return keys
}

func interactionStatCounterShardIndex(userID int64) int {
	if userID <= 0 {
		return 0
	}
	return int(userID % actionStatCounterShardCount)
}

func interactionStatField(actionType string) string {
	if actionType == domaininteraction.ActionTypeLike {
		return "like_count"
	}
	return "favorite_count"
}

func clampRedisCount(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

func hotMinuteKey(at time.Time) string {
	return fmt.Sprintf("feed:hot:minute:v1:%s", at.UTC().Truncate(time.Minute).Format("200601021504"))
}

func hotWindowKey(windowEnd time.Time) string {
	return fmt.Sprintf("feed:hot:window:v1:%d", windowEnd.UTC().Truncate(time.Minute).Unix())
}

func hotWindowMinuteKeys(windowEnd time.Time) []string {
	keys := make([]string, 0, hotWindowMinutes)
	for index := hotWindowMinutes - 1; index >= 0; index-- {
		keys = append(keys, hotMinuteKey(windowEnd.Add(-time.Duration(index)*time.Minute)))
	}
	return keys
}

func hotRankMember(videoID int64) string {
	return fmt.Sprintf("%020d", videoID)
}

func hotRankVideoID(member string) (int64, bool) {
	value := strings.TrimLeft(member, "0")
	if value == "" {
		return 0, false
	}
	videoID, err := strconv.ParseInt(value, 10, 64)
	return videoID, err == nil && videoID > 0
}

func cacheValueBytes(value any) ([]byte, bool) {
	switch typed := value.(type) {
	case nil:
		return nil, false
	case string:
		return []byte(typed), true
	case []byte:
		return typed, true
	default:
		return nil, false
	}
}
