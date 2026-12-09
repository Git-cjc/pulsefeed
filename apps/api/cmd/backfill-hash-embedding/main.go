package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	domainembedding "github.com/Git-cjc/pulsefeed/internal/domain/embedding"
	domainvideo "github.com/Git-cjc/pulsefeed/internal/domain/video"
	infraconfig "github.com/Git-cjc/pulsefeed/internal/infra/config"
	infradatabase "github.com/Git-cjc/pulsefeed/internal/infra/database"
	infraembedding "github.com/Git-cjc/pulsefeed/internal/infra/persistence/embedding"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type row struct {
	ID                 int64
	Title, Description string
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
	repo, vectorizer := infraembedding.New(db), domainembedding.NewHashNgramVectorizer()
	var after int64
	fixed := 0
	for {
		var rows []row
		err := db.WithContext(context.Background()).Table("video v").Select("v.id,v.title,v.description").Joins("LEFT JOIN video_embedding e ON e.video_id=v.id AND e.model=?", vectorizer.Model()).Where("v.status=? AND v.id>? AND e.video_id IS NULL", domainvideo.StatusPublished, after).Order("v.id").Limit(32).Scan(&rows).Error
		if err != nil {
			log.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		after = rows[len(rows)-1].ID
		for _, r := range rows {
			text := domainembedding.BuildVideoText(r.Title, r.Description)
			vector := vectorizer.Vectorize(text)
			raw, _ := json.Marshal(vector)
			if err := repo.SaveVideoEmbedding(context.Background(), domainembedding.NewVideoEmbedding(r.ID, vectorizer.Model(), vector, domainembedding.TextHash(text), string(raw))); err != nil {
				log.Printf("video_id=%d failed: %v", r.ID, err)
				continue
			}
			fixed++
		}
	}
	fmt.Printf("hash_backfill_success=%d\n", fixed)
}
