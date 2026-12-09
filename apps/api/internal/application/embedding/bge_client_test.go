package applicationembedding

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBGEClientEmbedsAndValidatesPrototypeContract(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/embeddings" || r.Method != http.MethodPost {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		vector := "1," + strings.Repeat("0,", 510) + "0"
		_, _ = w.Write([]byte(fmt.Sprintf(`{"model":"%s","dimensions":512,"normalized":true,"embeddings":[[%s]]}`, BGEModel, vector)))
	}))
	defer server.Close()

	client := NewBGEClient(BGEClientConfig{BaseURL: server.URL, Timeout: time.Second})
	vectors, err := client.EmbedContents(context.Background(), []VideoContent{{Title: "篮球", Description: "投篮"}})
	if err != nil {
		t.Fatalf("embed: %v", err)
	}
	if len(vectors) != 1 || len(vectors[0]) != BGEDimension || vectors[0][0] != 1 {
		t.Fatalf("vectors = %#v", vectors)
	}
}

func TestBGEClientRejectsInvalidVectors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"model":"wrong","dimensions":512,"normalized":false,"embeddings":[[]]}`))
	}))
	defer server.Close()

	client := NewBGEClient(BGEClientConfig{BaseURL: server.URL, Timeout: time.Second})
	if _, err := client.EmbedContents(context.Background(), []VideoContent{{Title: "篮球"}}); err == nil {
		t.Fatal("expected invalid BGE response to be rejected")
	}
}
