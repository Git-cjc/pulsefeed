package test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	applicationrecommendation "github.com/Git-cjc/pulsefeed/internal/application/recommendation"
	domainembedding "github.com/Git-cjc/pulsefeed/internal/domain/embedding"
	domainexposure "github.com/Git-cjc/pulsefeed/internal/domain/exposure"
	domainvideo "github.com/Git-cjc/pulsefeed/internal/domain/video"
	infraembedding "github.com/Git-cjc/pulsefeed/internal/infra/persistence/embedding"
	infraexposure "github.com/Git-cjc/pulsefeed/internal/infra/persistence/exposure"
	inframigration "github.com/Git-cjc/pulsefeed/internal/infra/persistence/migration"
	infrarecommendation "github.com/Git-cjc/pulsefeed/internal/infra/persistence/recommendation"
	infravideo "github.com/Git-cjc/pulsefeed/internal/infra/persistence/video"

	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestExposureMySQLV2Idempotency(t *testing.T) {
	dsn := os.Getenv("PULSEFEED_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set PULSEFEED_TEST_MYSQL_DSN to run MySQL integration tests")
	}
	db, err := gorm.Open(gormmysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open test mysql: %v", err)
	}
	if err := inframigration.AutoMigrate(db); err != nil {
		t.Fatalf("migrate test mysql: %v", err)
	}

	now := time.Now().UTC()
	unique := fmt.Sprintf("%d", now.UnixNano())
	video := infravideo.VideoModel{
		AuthorID: 9001, Title: "integration video", MediaURL: "/uploads/video/test.mp4", CoverURL: "/uploads/cover/test.jpg",
		Status: domainvideo.StatusPublished, PublishedAt: &now,
	}
	if err := db.Create(&video).Error; err != nil {
		t.Fatalf("create published video: %v", err)
	}

	event, err := domainexposure.NewViewEventWithInput(domainexposure.CreateInput{
		UserID: 9002, VideoID: video.ID, EventID: "mysql-v2-event-" + unique, SessionID: "mysql-v2-session-" + unique, EventVersion: domainexposure.EventVersionV2,
		Scene: "recommend", RequestID: "mysql-v2-request-" + unique, EventType: domainexposure.EventTypeExposed,
	})
	if err != nil {
		t.Fatalf("build v2 event: %v", err)
	}

	repo := infraexposure.New(db)
	first, firstExposure, created, err := repo.SaveViewEvent(context.Background(), event)
	if err != nil || !created || firstExposure == nil {
		t.Fatalf("first save = event=%+v exposure=%+v created=%v err=%v", first, firstExposure, created, err)
	}
	second, secondExposure, created, err := repo.SaveViewEvent(context.Background(), event)
	if err != nil || created {
		t.Fatalf("duplicate save = event=%+v exposure=%+v created=%v err=%v", second, secondExposure, created, err)
	}
	if second.ID != first.ID || secondExposure == nil || secondExposure.ExposureCount != 1 {
		t.Fatalf("duplicate changed persisted data: first=%+v second=%+v exposure=%+v", first, second, secondExposure)
	}

	play, err := domainexposure.NewViewEventWithInput(domainexposure.CreateInput{
		UserID: 9002, VideoID: video.ID, EventID: "mysql-v2-play-" + unique, SessionID: "mysql-v2-session-" + unique, EventVersion: domainexposure.EventVersionV2,
		Scene: "recommend", RequestID: "mysql-v2-request-" + unique, EventType: domainexposure.EventTypePlay,
		WatchMs: 10_000, PositionMs: intPtr(10_000), DurationMs: intPtr(30_000),
	})
	if err != nil {
		t.Fatalf("build terminal play event: %v", err)
	}
	if _, _, created, err := repo.SaveViewEvent(context.Background(), play); err != nil || !created {
		t.Fatalf("save terminal play = created=%v err=%v", created, err)
	}
	complete, err := domainexposure.NewViewEventWithInput(domainexposure.CreateInput{
		UserID: 9002, VideoID: video.ID, EventID: "mysql-v2-complete-" + unique, SessionID: "mysql-v2-session-" + unique, EventVersion: domainexposure.EventVersionV2,
		Scene: "recommend", RequestID: "mysql-v2-request-" + unique, EventType: domainexposure.EventTypeComplete,
		WatchMs: 25_000, PositionMs: intPtr(29_000), DurationMs: intPtr(30_000),
	})
	if err != nil {
		t.Fatalf("build duplicate terminal event: %v", err)
	}
	if _, _, _, err := repo.SaveViewEvent(context.Background(), complete); !errors.Is(err, domainexposure.ErrEventIDConflict) {
		t.Fatalf("expected same-session terminal conflict, got %v", err)
	}
}

func TestExposureMySQLCompleteEventChangesRecommendationRanking(t *testing.T) {
	dsn := os.Getenv("PULSEFEED_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set PULSEFEED_TEST_MYSQL_DSN to run MySQL integration tests")
	}
	db, err := gorm.Open(gormmysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open test mysql: %v", err)
	}
	if err := inframigration.AutoMigrate(db); err != nil {
		t.Fatalf("migrate test mysql: %v", err)
	}

	now := time.Now().UTC()
	unique := fmt.Sprintf("%d", now.UnixNano())
	newVideo := func(title string) infravideo.VideoModel {
		return infravideo.VideoModel{
			AuthorID: 9100 + time.Now().UnixNano()%100000, Title: title, MediaURL: "/uploads/video/test.mp4", CoverURL: "/uploads/cover/test.jpg",
			Status: domainvideo.StatusPublished, PublishedAt: &now,
		}
	}
	watched := newVideo("basketball watched")
	basketball := newVideo("basketball candidate")
	food := newVideo("food candidate")
	for _, video := range []*infravideo.VideoModel{&watched, &basketball, &food} {
		if err := db.Create(video).Error; err != nil {
			t.Fatalf("create video %q: %v", video.Title, err)
		}
	}
	for _, embedding := range []infraembedding.VideoEmbeddingModel{
		{VideoID: watched.ID, Model: domainembedding.HashNgramModel, Dimension: 2, EmbeddingJSON: `[1,0]`, TextHash: "watched"},
		{VideoID: basketball.ID, Model: domainembedding.HashNgramModel, Dimension: 2, EmbeddingJSON: `[1,0]`, TextHash: "basketball"},
		{VideoID: food.ID, Model: domainembedding.HashNgramModel, Dimension: 2, EmbeddingJSON: `[0,1]`, TextHash: "food"},
	} {
		if err := db.Create(&embedding).Error; err != nil {
			t.Fatalf("create embedding: %v", err)
		}
	}

	completed, err := domainexposure.NewViewEventWithInput(domainexposure.CreateInput{
		UserID: 9199, VideoID: watched.ID, EventID: "ranking-complete-" + unique, SessionID: "ranking-session-" + unique, EventVersion: domainexposure.EventVersionV2,
		Scene: "recommend", RequestID: "ranking-request-" + unique, EventType: domainexposure.EventTypeComplete,
		WatchMs: 25000, PositionMs: intPtr(29000), DurationMs: intPtr(30000),
	})
	if err != nil {
		t.Fatalf("build completed event: %v", err)
	}
	if _, _, _, err := infraexposure.New(db).SaveViewEvent(context.Background(), completed); err != nil {
		t.Fatalf("save completed event: %v", err)
	}

	recommendationRepo := infrarecommendation.New(db)
	profile, hasProfile, err := recommendationRepo.LoadUserInterestVector(context.Background(), 9199, domainembedding.HashNgramModel)
	if err != nil || !hasProfile || len(profile) != 2 {
		t.Fatalf("interest profile = %v has=%v err=%v", profile, hasProfile, err)
	}
	result, err := applicationrecommendation.New(recommendationRepo).Recommend(context.Background(), applicationrecommendation.CandidateRequest{
		UserID: 9199, Scene: "recommend", RequestID: "ranking-request-" + unique, Limit: 20,
	})
	if err != nil {
		t.Fatalf("recommend after completed event: %v", err)
	}
	scores := map[int64]float64{}
	for _, candidate := range result.Candidates {
		scores[candidate.VideoID] = candidate.RankScore
	}
	if scores[basketball.ID] <= scores[food.ID] {
		t.Fatalf("basketball score should exceed food after basketball completion: basketball=%f food=%f", scores[basketball.ID], scores[food.ID])
	}
}

func intPtr(value int) *int {
	return &value
}
