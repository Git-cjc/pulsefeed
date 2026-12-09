package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	applicationembedding "github.com/Git-cjc/pulsefeed/internal/application/embedding"
	domainembedding "github.com/Git-cjc/pulsefeed/internal/domain/embedding"
	domainvideo "github.com/Git-cjc/pulsefeed/internal/domain/video"
	infraconfig "github.com/Git-cjc/pulsefeed/internal/infra/config"
	infradatabase "github.com/Git-cjc/pulsefeed/internal/infra/database"
	infraembedding "github.com/Git-cjc/pulsefeed/internal/infra/persistence/embedding"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type videoRow struct {
	ID          int64
	Title       string
	Description string
}

func main() {
	cfg, err := infraconfig.LoadConfig("./configs/config.yaml")
	if err != nil {
		log.Fatal(err)
	}
	sqlDB, err := infradatabase.New(cfg.Database)
	if err != nil {
		log.Fatal(err)
	}
	defer sqlDB.Close()
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		log.Fatal(err)
	}
	batch := envInt("PULSEFEED_BGE_BACKFILL_BATCH_SIZE", 16)
	checkOnly := os.Getenv("PULSEFEED_BGE_BACKFILL_CHECK_ONLY") == "true"
	total, existing, err := counts(context.Background(), db)
	if err != nil {
		log.Fatal(err)
	}
	initialExisting := existing
	if checkOnly {
		printStats(total, existing, 0, 0, 0)
		return
	}
	url := strings.TrimSpace(os.Getenv("PULSEFEED_BGE_BASE_URL"))
	if url == "" {
		log.Fatal("PULSEFEED_BGE_BASE_URL is required")
	}
	client := applicationembedding.NewBGEClient(applicationembedding.BGEClientConfig{BaseURL: url, Timeout: 5 * time.Second, MaxRetries: 3})
	repo := infraembedding.New(db)
	var ok, failed, skipped int
	var after int64
	for {
		var rows []videoRow
		err = db.WithContext(context.Background()).Table("video AS v").Select("v.id, v.title, v.description").Joins("LEFT JOIN video_embedding AS ve ON ve.video_id = v.id AND ve.model = ?", applicationembedding.BGEEmbeddingModel).Where("v.status = ? AND v.id > ? AND ve.video_id IS NULL", domainvideo.StatusPublished, after).Order("v.id ASC").Limit(batch).Scan(&rows).Error
		if err != nil {
			log.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		after = rows[len(rows)-1].ID
		contents := make([]applicationembedding.VideoContent, len(rows))
		for i, row := range rows {
			contents[i] = applicationembedding.VideoContent{Title: row.Title, Description: row.Description}
		}
		vectors, callErr := client.EmbedContents(context.Background(), contents)
		if callErr != nil {
			failed += len(rows)
			log.Printf("batch after=%d failed: %v", after, callErr)
			continue
		}
		for i, row := range rows {
			text := domainembedding.BuildVideoText(row.Title, row.Description)
			raw, _ := jsonMarshal(vectors[i])
			emb := domainembedding.NewVideoEmbedding(row.ID, applicationembedding.BGEEmbeddingModel, vectors[i], domainembedding.TextHash(text), raw)
			if err := repo.SaveVideoEmbedding(context.Background(), emb); err != nil {
				failed++
			} else {
				ok++
			}
		}
	}
	_, existing, _ = counts(context.Background(), db)
	skipped = initialExisting
	printStats(total, existing, ok, failed, skipped)
}

func jsonMarshal(v []float64) (string, error) { b, err := json.Marshal(v); return string(b), err }
func counts(ctx context.Context, db *gorm.DB) (int, int, error) {
	var total, existing int64
	if err := db.WithContext(ctx).Table("video").Where("status = ?", domainvideo.StatusPublished).Count(&total).Error; err != nil {
		return 0, 0, err
	}
	if err := db.WithContext(ctx).Table("video AS v").Joins("JOIN video_embedding AS ve ON ve.video_id = v.id AND ve.model = ?", applicationembedding.BGEEmbeddingModel).Where("v.status = ?", domainvideo.StatusPublished).Count(&existing).Error; err != nil {
		return 0, 0, err
	}
	return int(total), int(existing), nil
}
func printStats(total, existing, ok, failed, skipped int) {
	coverage := 0.0
	if total > 0 {
		coverage = float64(existing) * 100 / float64(total)
	}
	fmt.Printf("published=%d existing_bge=%d success=%d failed=%d skipped=%d coverage=%.2f%%\n", total, existing, ok, failed, skipped, coverage)
}
func envInt(key string, fallback int) int {
	v, _ := strconv.Atoi(os.Getenv(key))
	if v <= 0 {
		return fallback
	}
	return v
}
