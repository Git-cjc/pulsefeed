package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	infraconfig "github.com/Git-cjc/pulsefeed/internal/infra/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	dlq          = "pulsefeed.video.embedding.dlq"
	stagingQueue = "pulsefeed.video.embedding.dlq.replay-staging"
	lockQueue    = "pulsefeed.video.embedding.dlq.replay-lock"
	exchange     = "pulsefeed.video"
	mainRouting  = "video.embedding.return"
)

type replayTarget struct {
	messageID string
	videoID   int64
}
type publishedEventBody struct {
	VideoID *int64 `json:"video_id"`
}

func main() {
	messageID := flag.String("message-id", "", "exact DLQ MessageId")
	videoID := flag.Int64("video-id", 0, "video_id parsed from the original message body")
	confirm := flag.Bool("confirm", false, "publish after dry-run")
	reason := flag.String("reason", "manual recovery", "replay audit reason")
	recoverStaged := flag.Bool("recover-staged", false, "restore messages from an interrupted DLQ scan")
	flag.Parse()
	target := replayTarget{messageID: strings.TrimSpace(*messageID), videoID: *videoID}
	if !*recoverStaged && target.messageID == "" && target.videoID <= 0 {
		log.Fatal("one of --message-id or --video-id is required")
	}
	if target.videoID < 0 {
		log.Fatal("--video-id must be positive")
	}
	cfg, err := infraconfig.LoadConfig("./configs/config.yaml")
	if err != nil {
		log.Fatal(err)
	}
	conn, err := amqp.Dial(cfg.RabbitMQ.URL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()
	if err := acquireReplayLock(ch); err != nil {
		log.Fatalf("another DLQ scan may be running: %v", err)
	}
	if err := declareStagingQueue(ch); err != nil {
		log.Fatal(err)
	}
	if err := ch.Confirm(false); err != nil {
		log.Fatal(err)
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	if *recoverStaged {
		count, err := restoreStaging(ch, confirms)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("restored %d staged DLQ messages\n", count)
		return
	}
	if state, err := ch.QueueInspect(stagingQueue); err != nil {
		log.Fatal(err)
	} else if state.Messages > 0 {
		log.Fatalf("%d messages remain in %s; run with --recover-staged first", state.Messages, stagingQueue)
	}
	delivery, parsedVideoID, staged, err := scanDLQ(ch, confirms, target)
	if err != nil {
		if restored, restoreErr := restoreStaging(ch, confirms); restoreErr != nil {
			log.Printf("scan failed: %v; staged recovery also failed after %d restored: %v", err, restored, restoreErr)
		} else {
			log.Printf("scan failed: %v; restored %d non-matching messages", err, restored)
		}
		log.Fatal(err)
	}
	if restored, err := restoreStaging(ch, confirms); err != nil {
		_ = delivery.Nack(false, true)
		log.Fatalf("target found after staging %d messages, but restore failed after %d restored: %v", staged, restored, err)
	}
	fmt.Printf("dry-run video_id=%d message_id=%q bytes=%d retries=%v failure=%v\n", parsedVideoID, delivery.MessageId, len(delivery.Body), delivery.Headers["x-embedding-retry-count"], delivery.Headers["x-embedding-failure"])
	if !*confirm {
		if err := delivery.Nack(false, true); err != nil {
			log.Printf("dry-run could not requeue target delivery: %v", err)
		}
		return
	}
	headers := cloneHeaders(delivery.Headers)
	delete(headers, "x-embedding-retry-count")
	headers["x-embedding-replayed-at"] = time.Now().UTC().Format(time.RFC3339Nano)
	headers["x-embedding-replay-reason"] = *reason
	if err := publishAndConfirm(ch, confirms, exchange, mainRouting, publishingFromDelivery(delivery, headers)); err != nil {
		_ = delivery.Nack(false, true)
		log.Fatalf("replay publish was not confirmed; original DLQ message retained: %v", err)
	}
	if err := delivery.Ack(false); err != nil {
		log.Printf("replay was confirmed but original DLQ ack failed: %v; duplicate delivery is safe by MySQL upsert", err)
	}
	fmt.Println("replayed")
}

func acquireReplayLock(ch *amqp.Channel) error {
	_, err := ch.QueueDeclare(lockQueue, false, true, true, false, nil)
	return err
}
func declareStagingQueue(ch *amqp.Channel) error {
	_, err := ch.QueueDeclare(stagingQueue, true, false, false, false, nil)
	return err
}

func scanDLQ(ch *amqp.Channel, confirms <-chan amqp.Confirmation, target replayTarget) (amqp.Delivery, int64, int, error) {
	state, err := ch.QueueInspect(dlq)
	if err != nil {
		return amqp.Delivery{}, 0, 0, err
	}
	if state.Messages == 0 {
		return amqp.Delivery{}, 0, 0, errors.New("DLQ is empty")
	}
	for scanned := 0; scanned < state.Messages; scanned++ {
		delivery, ok, err := ch.Get(dlq, false)
		if err != nil {
			return amqp.Delivery{}, 0, scanned, err
		}
		if !ok {
			return amqp.Delivery{}, 0, scanned, errors.New("DLQ changed while scanning; target not found")
		}
		matched, videoID, matchErr := matchesTarget(delivery, target)
		if matchErr == nil && matched {
			return delivery, videoID, scanned, nil
		}
		if err := stageDelivery(ch, confirms, delivery); err != nil {
			_ = delivery.Nack(false, true)
			return amqp.Delivery{}, 0, scanned, fmt.Errorf("stage non-matching DLQ message: %w", err)
		}
		if err := delivery.Ack(false); err != nil {
			return amqp.Delivery{}, 0, scanned + 1, fmt.Errorf("ack staged DLQ message: %w", err)
		}
	}
	return amqp.Delivery{}, 0, state.Messages, errors.New("target message not found in bounded DLQ scan")
}

func matchesTarget(delivery amqp.Delivery, target replayTarget) (bool, int64, error) {
	var body publishedEventBody
	if err := json.Unmarshal(delivery.Body, &body); err != nil {
		return false, 0, fmt.Errorf("parse video_id from message body: %w", err)
	}
	if body.VideoID == nil || *body.VideoID <= 0 {
		return false, 0, errors.New("message body has no positive video_id")
	}
	if target.messageID != "" && delivery.MessageId != target.messageID {
		return false, *body.VideoID, nil
	}
	if target.videoID > 0 && *body.VideoID != target.videoID {
		return false, *body.VideoID, nil
	}
	return true, *body.VideoID, nil
}

func stageDelivery(ch *amqp.Channel, confirms <-chan amqp.Confirmation, delivery amqp.Delivery) error {
	return publishAndConfirm(ch, confirms, "", stagingQueue, publishingFromDelivery(delivery, cloneHeaders(delivery.Headers)))
}

func restoreStaging(ch *amqp.Channel, confirms <-chan amqp.Confirmation) (int, error) {
	restored := 0
	for {
		delivery, ok, err := ch.Get(stagingQueue, false)
		if err != nil {
			return restored, err
		}
		if !ok {
			return restored, nil
		}
		if err := publishAndConfirm(ch, confirms, "", dlq, publishingFromDelivery(delivery, cloneHeaders(delivery.Headers))); err != nil {
			_ = delivery.Nack(false, true)
			return restored, fmt.Errorf("restore staged message: %w", err)
		}
		if err := delivery.Ack(false); err != nil {
			return restored, fmt.Errorf("ack restored staged message: %w", err)
		}
		restored++
	}
}

func publishAndConfirm(ch *amqp.Channel, confirms <-chan amqp.Confirmation, exchange, routing string, message amqp.Publishing) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ch.PublishWithContext(ctx, exchange, routing, true, false, message); err != nil {
		return err
	}
	select {
	case confirmation := <-confirms:
		if !confirmation.Ack {
			return errors.New("publisher confirm nacked")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func publishingFromDelivery(delivery amqp.Delivery, headers amqp.Table) amqp.Publishing {
	return amqp.Publishing{Headers: headers, ContentType: delivery.ContentType, ContentEncoding: delivery.ContentEncoding, DeliveryMode: amqp.Persistent, Priority: delivery.Priority, CorrelationId: delivery.CorrelationId, ReplyTo: delivery.ReplyTo, Expiration: delivery.Expiration, MessageId: delivery.MessageId, Timestamp: delivery.Timestamp, Type: delivery.Type, UserId: delivery.UserId, AppId: delivery.AppId, Body: delivery.Body}
}
func cloneHeaders(headers amqp.Table) amqp.Table {
	cloned := amqp.Table{}
	for key, value := range headers {
		cloned[key] = value
	}
	return cloned
}
