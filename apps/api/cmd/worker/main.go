package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	applicationembedding "github.com/Git-cjc/pulsefeed/internal/application/embedding"
	applicationexposure "github.com/Git-cjc/pulsefeed/internal/application/exposure"
	applicationinteraction "github.com/Git-cjc/pulsefeed/internal/application/interaction"
	applicationoutbox "github.com/Git-cjc/pulsefeed/internal/application/outbox"
	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	infracache "github.com/Git-cjc/pulsefeed/internal/infra/cache"
	infraconfig "github.com/Git-cjc/pulsefeed/internal/infra/config"
	infradatabase "github.com/Git-cjc/pulsefeed/internal/infra/database"
	inframetrics "github.com/Git-cjc/pulsefeed/internal/infra/metrics"
	inframq "github.com/Git-cjc/pulsefeed/internal/infra/mq"
	infraembedding "github.com/Git-cjc/pulsefeed/internal/infra/persistence/embedding"
	infrafeed "github.com/Git-cjc/pulsefeed/internal/infra/persistence/feed"
	infrainteraction "github.com/Git-cjc/pulsefeed/internal/infra/persistence/interaction"
	infraoutbox "github.com/Git-cjc/pulsefeed/internal/infra/persistence/outbox"

	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
)

const configPath = "./configs/config.yaml"

func main() {
	cfg, err := infraconfig.LoadConfig(configPath)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}
	if cfg.RabbitMQ.URL == "" {
		log.Fatal("rabbitmq url is required for worker")
	}
	if cfg.Redis.Addr == "" {
		log.Fatal("redis addr is required for worker")
	}

	sqlDB, err := infradatabase.New(cfg.Database)
	if err != nil {
		log.Fatalf("init database failed: %v", err)
	}
	defer closeSQL(sqlDB)

	gormDB, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		log.Fatalf("init gorm failed: %v", err)
	}
	rabbitMQ, err := inframq.NewRabbitMQ(cfg.RabbitMQ)
	if err != nil {
		log.Fatalf("init rabbitmq failed: %v", err)
	}
	defer closeRabbitMQ(rabbitMQ)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		if err := inframetrics.RunServer(ctx, ":9091"); err != nil {
			log.Printf("metrics server failed: %v", err)
		}
	}()

	if err := startWorkers(ctx, cfg, gormDB, rabbitMQ); err != nil {
		log.Fatalf("start workers failed: %v", err)
	}
	log.Println("pulsefeed worker is running")
	<-ctx.Done()
	log.Println("pulsefeed worker stopped")
}

func startWorkers(ctx context.Context, cfg *infraconfig.Config, gormDB *gorm.DB, rabbitMQ *inframq.RabbitMQ) error {
	outboxPublisher := applicationoutbox.NewPublisher(infraoutbox.New(gormDB), rabbitMQ)
	outboxPublisher.Start(ctx, time.Second)
	rabbitMQ.MonitorExposureQueues(ctx, 15*time.Second)
	redisClient := infracache.NewRedisClient(cfg.Redis)
	feedCache := infracache.NewFeedCache(redisClient)

	interactionRepo := infrainteraction.New(gormDB)
	actionWorker := applicationinteraction.NewActionWorker(interactionRepo, rabbitMQ)
	if err := actionWorker.Start(ctx); err != nil {
		return err
	}

	feedRepo := infrafeed.New(gormDB)
	feedPreheater := applicationvideo.NewFeedPreheater(feedRepo, feedCache)
	fanoutWorker := applicationvideo.NewFanoutWorker(feedRepo, rabbitMQ, feedCache, feedPreheater)
	if err := fanoutWorker.Start(ctx); err != nil {
		return err
	}
	deletionWorker := applicationvideo.NewVideoDeletionWorker(feedRepo, rabbitMQ, feedCache)
	if err := deletionWorker.Start(ctx); err != nil {
		return err
	}

	embeddingRepo := infraembedding.New(gormDB)
	embeddingOptions := []applicationembedding.Option{}
	if bgeURL := strings.TrimSpace(os.Getenv("PULSEFEED_BGE_BASE_URL")); bgeURL != "" {
		embeddingOptions = append(embeddingOptions, applicationembedding.WithBGEEmbedder(applicationembedding.NewBGEClient(applicationembedding.BGEClientConfig{
			BaseURL:    bgeURL,
			Timeout:    5 * time.Second,
			MaxRetries: 3,
		})))
	}
	embeddingService := applicationembedding.New(embeddingRepo, nil, embeddingOptions...)
	embeddingWorker := applicationembedding.NewVideoEmbeddingWorker(embeddingService, rabbitMQ)
	if err := embeddingWorker.Start(ctx); err != nil {
		return err
	}

	viewEventOptions := []applicationexposure.WorkerOption{}
	if testFailures, _ := strconv.Atoi(os.Getenv("PULSEFEED_TEST_VIEW_EVENT_FAIL_COUNT")); testFailures > 0 {
		log.Printf("view event test failure injection enabled: %d", testFailures)
		viewEventOptions = append(viewEventOptions, applicationexposure.WithTestFailures(testFailures))
	}
	viewEventWorker := applicationexposure.NewViewEventWorker(rabbitMQ, viewEventOptions...)
	return viewEventWorker.Start(ctx)
}

func closeSQL(db *sql.DB) {
	if db != nil {
		_ = db.Close()
	}
}

func closeRabbitMQ(rabbitMQ *inframq.RabbitMQ) {
	if rabbitMQ != nil {
		_ = rabbitMQ.Close()
	}
}
