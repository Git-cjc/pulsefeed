package applicationembedding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"
)

const BGEModel = "BAAI/bge-small-zh-v1.5@7999e1d3359715c523056ef9478215996d62a620"
const BGEEmbeddingModel = "bge-small-zh-v1.5"
const BGEDimension = 512

var ErrInvalidBGEResponse = errors.New("invalid BGE embedding response")
var ErrBGEUnavailable = errors.New("BGE embedding service unavailable")

type VideoContent struct {
	Title       string `json:"title"`
	Description string `json:"description"`
}

type BGEClientConfig struct {
	BaseURL           string
	Timeout           time.Duration
	ExpectedModel     string
	ExpectedDimension int
	MaxRetries        int
}

type BGEClient struct {
	baseURL   string
	client    *http.Client
	model     string
	dimension int
	retries   int
}

func NewBGEClient(cfg BGEClientConfig) *BGEClient {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.ExpectedModel == "" {
		cfg.ExpectedModel = BGEModel
	}
	if cfg.ExpectedDimension <= 0 {
		cfg.ExpectedDimension = BGEDimension
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	return &BGEClient{baseURL: strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"), client: &http.Client{Timeout: cfg.Timeout}, model: cfg.ExpectedModel, dimension: cfg.ExpectedDimension, retries: cfg.MaxRetries}
}

func (c *BGEClient) EmbedContents(ctx context.Context, contents []VideoContent) ([][]float64, error) {
	if c == nil || c.baseURL == "" {
		return nil, ErrBGEUnavailable
	}
	if len(contents) == 0 {
		return nil, fmt.Errorf("%w: empty contents", ErrInvalidBGEResponse)
	}
	payload, err := json.Marshal(map[string]any{"contents": contents})
	if err != nil {
		return nil, err
	}
	var last error
	for attempt := 0; attempt < c.retries; attempt++ {
		vectors, retryable, err := c.request(ctx, payload, len(contents))
		if err == nil {
			return vectors, nil
		}
		last = err
		if !retryable || attempt+1 == c.retries {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		}
	}
	return nil, last
}

func (c *BGEClient) request(ctx context.Context, payload []byte, want int) ([][]float64, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/embeddings", bytes.NewReader(payload))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("%w: %v", ErrBGEUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode >= 500 {
		return nil, true, fmt.Errorf("%w: status %d", ErrBGEUnavailable, resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, false, fmt.Errorf("%w: status %d", ErrInvalidBGEResponse, resp.StatusCode)
	}
	var body struct {
		Model      string      `json:"model"`
		Dimensions int         `json:"dimensions"`
		Normalized bool        `json:"normalized"`
		Embeddings [][]float64 `json:"embeddings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrInvalidBGEResponse, err)
	}
	if body.Model != c.model || body.Dimensions != c.dimension || !body.Normalized || len(body.Embeddings) != want {
		return nil, false, ErrInvalidBGEResponse
	}
	for _, vector := range body.Embeddings {
		if len(vector) != c.dimension || !validVector(vector) {
			return nil, false, ErrInvalidBGEResponse
		}
	}
	return body.Embeddings, false, nil
}

func validVector(vector []float64) bool {
	var norm float64
	for _, value := range vector {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
		norm += value * value
	}
	return norm > 0
}
