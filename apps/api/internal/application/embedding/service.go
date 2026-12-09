package applicationembedding

import (
	"context"
	"encoding/json"
	"errors"
	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	domainembedding "github.com/Git-cjc/pulsefeed/internal/domain/embedding"
)

var ErrSaveVideoEmbeddingFailed = errors.New("failed to save video embedding")
var ErrMarshalEmbeddingFailed = errors.New("failed to marshal embedding")

type Service struct {
	repo       domainembedding.Repository
	vectorizer domainembedding.Vectorizer
	bge        BGEEmbedder
}

// BGEEmbedder 是 Python BGE 服务的最小边界，便于 Worker 保持单一消费链路。
type BGEEmbedder interface {
	EmbedContents(ctx context.Context, contents []VideoContent) ([][]float64, error)
}

type Option func(*Service)

func WithBGEEmbedder(embedder BGEEmbedder) Option {
	return func(s *Service) { s.bge = embedder }
}

type GenerateVideoEmbeddingResult struct {
	Embedding        *domainembedding.VideoEmbedding
	CreatedOrUpdated bool
}

func New(repo domainembedding.Repository, vectorizer domainembedding.Vectorizer, options ...Option) *Service {
	if vectorizer == nil {
		vectorizer = domainembedding.NewHashNgramVectorizer()
	}
	service := &Service{
		repo:       repo,
		vectorizer: vectorizer,
	}
	for _, option := range options {
		option(service)
	}
	return service
}

// GenerateForPublishedVideo 根据视频发布事件生成并保存视频内容向量。
func (s *Service) GenerateForPublishedVideo(ctx context.Context, event *applicationvideo.PublishedEvent) (*GenerateVideoEmbeddingResult, error) {
	if event == nil || event.VideoID <= 0 {
		return &GenerateVideoEmbeddingResult{}, nil
	}

	text := domainembedding.BuildVideoText(event.Title, event.Description)
	vector := s.vectorizer.Vectorize(text)
	content, err := json.Marshal(vector)
	if err != nil {
		return nil, ErrMarshalEmbeddingFailed
	}

	embedding := domainembedding.NewVideoEmbedding(
		event.VideoID,
		s.vectorizer.Model(),
		vector,
		domainembedding.TextHash(text),
		string(content),
	)
	if err := s.repo.SaveVideoEmbedding(ctx, embedding); err != nil {
		return nil, ErrSaveVideoEmbeddingFailed
	}
	if s.bge != nil {
		vectors, err := s.bge.EmbedContents(ctx, []VideoContent{{Title: event.Title, Description: event.Description}})
		if err != nil {
			return nil, err
		}
		if len(vectors) != 1 || len(vectors[0]) != BGEDimension || !validVector(vectors[0]) {
			return nil, ErrInvalidBGEResponse
		}
		bgeContent, err := json.Marshal(vectors[0])
		if err != nil {
			return nil, ErrMarshalEmbeddingFailed
		}
		bgeEmbedding := domainembedding.NewVideoEmbedding(event.VideoID, BGEEmbeddingModel, vectors[0], domainembedding.TextHash(text), string(bgeContent))
		if err := s.repo.SaveVideoEmbedding(ctx, bgeEmbedding); err != nil {
			return nil, ErrSaveVideoEmbeddingFailed
		}
	}

	return &GenerateVideoEmbeddingResult{
		Embedding:        embedding,
		CreatedOrUpdated: true,
	}, nil
}
