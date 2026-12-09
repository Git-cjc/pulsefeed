package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	applicationembedding "github.com/Git-cjc/pulsefeed/internal/application/embedding"
	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	domainembedding "github.com/Git-cjc/pulsefeed/internal/domain/embedding"
)

type memoryVideoEmbeddingRepo struct {
	items map[string]*domainembedding.VideoEmbedding
}

func newMemoryVideoEmbeddingRepo() *memoryVideoEmbeddingRepo {
	return &memoryVideoEmbeddingRepo{items: map[string]*domainembedding.VideoEmbedding{}}
}

func (r *memoryVideoEmbeddingRepo) SaveVideoEmbedding(ctx context.Context, embedding *domainembedding.VideoEmbedding) error {
	r.items[videoEmbeddingKey(embedding.VideoID, embedding.Model)] = cloneVideoEmbedding(embedding)
	return nil
}

func (r *memoryVideoEmbeddingRepo) FindVideoEmbedding(ctx context.Context, videoID int64, model string) (*domainembedding.VideoEmbedding, error) {
	item, exists := r.items[videoEmbeddingKey(videoID, model)]
	if !exists {
		return nil, domainembedding.ErrVideoEmbeddingNotFound
	}
	return cloneVideoEmbedding(item), nil
}

func TestVideoEmbeddingWorkerWritesEmbedding(t *testing.T) {
	repo := newMemoryVideoEmbeddingRepo()
	service := applicationembedding.New(repo, domainembedding.NewHashNgramVectorizer())
	worker := applicationembedding.NewVideoEmbeddingWorker(service, nil)

	event := &applicationvideo.PublishedEvent{
		VideoID:     1001,
		AuthorID:    42,
		Title:       "篮球训练",
		Description: "投篮技巧",
		PublishedAt: time.Now(),
	}
	if err := worker.HandleVideoPublished(context.Background(), event); err != nil {
		t.Fatalf("handle video published: %v", err)
	}

	embedding, err := repo.FindVideoEmbedding(context.Background(), 1001, domainembedding.HashNgramModel)
	if err != nil {
		t.Fatalf("find video embedding: %v", err)
	}
	if embedding.VideoID != 1001 || embedding.Model != domainembedding.HashNgramModel || embedding.Dimension != domainembedding.HashNgramDimension {
		t.Fatalf("unexpected embedding metadata: %+v", embedding)
	}
	if embedding.TextHash != domainembedding.TextHash("篮球训练\n投篮技巧") {
		t.Fatalf("unexpected text hash: %s", embedding.TextHash)
	}
	if embedding.EmbeddingJSON == "" || len(embedding.Embedding) != domainembedding.HashNgramDimension {
		t.Fatalf("unexpected embedding payload: %+v", embedding)
	}
}

func TestVideoEmbeddingWorkerUpdatesByVideoAndModel(t *testing.T) {
	repo := newMemoryVideoEmbeddingRepo()
	service := applicationembedding.New(repo, domainembedding.NewHashNgramVectorizer())
	worker := applicationembedding.NewVideoEmbeddingWorker(service, nil)

	first := &applicationvideo.PublishedEvent{
		VideoID:     1002,
		AuthorID:    42,
		Title:       "篮球训练",
		Description: "投篮技巧",
		PublishedAt: time.Now(),
	}
	second := &applicationvideo.PublishedEvent{
		VideoID:     1002,
		AuthorID:    42,
		Title:       "美食探店",
		Description: "火锅推荐",
		PublishedAt: time.Now(),
	}

	if err := worker.HandleVideoPublished(context.Background(), first); err != nil {
		t.Fatalf("handle first video published: %v", err)
	}
	firstEmbedding, err := repo.FindVideoEmbedding(context.Background(), 1002, domainembedding.HashNgramModel)
	if err != nil {
		t.Fatalf("find first embedding: %v", err)
	}
	if err := worker.HandleVideoPublished(context.Background(), second); err != nil {
		t.Fatalf("handle second video published: %v", err)
	}
	secondEmbedding, err := repo.FindVideoEmbedding(context.Background(), 1002, domainembedding.HashNgramModel)
	if err != nil {
		t.Fatalf("find second embedding: %v", err)
	}

	if len(repo.items) != 1 {
		t.Fatalf("expected one video+model embedding, got %d", len(repo.items))
	}
	if firstEmbedding.TextHash == secondEmbedding.TextHash {
		t.Fatalf("embedding was not updated")
	}
}

func TestVideoEmbeddingWorkerKeepsHashWhenBGEGenerationFails(t *testing.T) {
	repo := newMemoryVideoEmbeddingRepo()
	service := applicationembedding.New(repo, domainembedding.NewHashNgramVectorizer(), applicationembedding.WithBGEEmbedder(failingBGEEmbedder{}))
	worker := applicationembedding.NewVideoEmbeddingWorker(service, nil)
	err := worker.HandleVideoPublished(context.Background(), &applicationvideo.PublishedEvent{VideoID: 1003, Title: "篮球训练", Description: "投篮技巧"})
	if err == nil {
		t.Fatal("expected BGE failure to be returned for message retry")
	}
	if _, err := repo.FindVideoEmbedding(context.Background(), 1003, domainembedding.HashNgramModel); err != nil {
		t.Fatalf("hash embedding must survive BGE failure: %v", err)
	}
}

type failingBGEEmbedder struct{}

func (failingBGEEmbedder) EmbedContents(context.Context, []applicationembedding.VideoContent) ([][]float64, error) {
	return nil, fmt.Errorf("BGE unavailable")
}

func cloneVideoEmbedding(embedding *domainembedding.VideoEmbedding) *domainembedding.VideoEmbedding {
	cloned := *embedding
	cloned.Embedding = append([]float64(nil), embedding.Embedding...)
	return &cloned
}

func videoEmbeddingKey(videoID int64, model string) string {
	return fmt.Sprintf("%d:%s", videoID, model)
}
