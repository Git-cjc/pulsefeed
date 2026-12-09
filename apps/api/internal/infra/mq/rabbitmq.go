package inframq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	applicationembedding "github.com/Git-cjc/pulsefeed/internal/application/embedding"
	applicationexposure "github.com/Git-cjc/pulsefeed/internal/application/exposure"
	applicationinteraction "github.com/Git-cjc/pulsefeed/internal/application/interaction"
	applicationvideo "github.com/Git-cjc/pulsefeed/internal/application/video"
	infraconfig "github.com/Git-cjc/pulsefeed/internal/infra/config"
	inframetrics "github.com/Git-cjc/pulsefeed/internal/infra/metrics"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultInteractionExchange = "pulsefeed.interaction"
const defaultActionChangedQueue = "pulsefeed.interaction.action_changed"
const defaultActionChangedRouting = "interaction.action_changed"
const defaultVideoExchange = "pulsefeed.video"
const defaultVideoPublishedQueue = "pulsefeed.video.published"
const defaultVideoDeletedQueue = "pulsefeed.video.deleted"
const defaultVideoEmbeddingQueue = "pulsefeed.video.embedding"
const defaultVideoEmbeddingRetryQueue = "pulsefeed.video.embedding.retry"
const defaultVideoEmbeddingDLQ = "pulsefeed.video.embedding.dlq"
const defaultVideoEmbeddingRetryRouting = "video.embedding.retry"
const defaultVideoEmbeddingDLQRouting = "video.embedding.dlq"
const defaultVideoEmbeddingReturnRouting = "video.embedding.return"
const embeddingRetryCountHeader = "x-embedding-retry-count"
const embeddingFailureHeader = "x-embedding-failure"
const maxEmbeddingRetries = 3
const embeddingRetryDelayMs = 5000
const defaultVideoPublishedRouting = "video.published"
const defaultVideoDeletedRouting = "video.deleted"
const defaultExposureExchange = "pulsefeed.exposure"
const defaultViewEventRecordedQueue = "pulsefeed.exposure.view_event_recorded"
const defaultViewEventRecordedRouting = "exposure.view_event_recorded"
const defaultViewEventRecordedRetryQueue = "pulsefeed.exposure.view_event_recorded.retry"
const defaultViewEventRecordedRetryRouting = "exposure.view_event_recorded.retry"
const defaultViewEventRecordedDLQ = "pulsefeed.exposure.view_event_recorded.dlq"
const defaultViewEventRecordedDLQRouting = "exposure.view_event_recorded.dlq"
const viewEventRetryCountHeader = "x-retry-count"
const maxViewEventRetries = 3
const viewEventRetryDelayMs = 5000

var ErrEmptyRabbitMQURL = errors.New("rabbitmq url is empty")

type RabbitMQ struct {
	conn             *amqp.Connection
	publishChannel   *amqp.Channel
	consumerChannel  *amqp.Channel
	transferChannel  *amqp.Channel
	transferConfirms <-chan amqp.Confirmation
	transferMu       sync.Mutex
	config           infraconfig.RabbitMQConfig
}

func NewRabbitMQ(cfg infraconfig.RabbitMQConfig) (*RabbitMQ, error) {
	cfg = normalizeRabbitMQConfig(cfg)
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, ErrEmptyRabbitMQURL
	}

	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return nil, err
	}
	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	consumerChannel, err := conn.Channel()
	if err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return nil, err
	}
	transferChannel, err := conn.Channel()
	if err != nil {
		_ = consumerChannel.Close()
		_ = channel.Close()
		_ = conn.Close()
		return nil, err
	}
	if err := transferChannel.Confirm(false); err != nil {
		_ = transferChannel.Close()
		_ = consumerChannel.Close()
		_ = channel.Close()
		_ = conn.Close()
		return nil, err
	}
	transferConfirms := transferChannel.NotifyPublish(make(chan amqp.Confirmation, 1))

	client := &RabbitMQ{
		conn:             conn,
		publishChannel:   channel,
		consumerChannel:  consumerChannel,
		transferChannel:  transferChannel,
		transferConfirms: transferConfirms,
		config:           cfg,
	}
	if err := client.ensureTopology(); err != nil {
		_ = client.Close()
		return nil, err
	}
	return client, nil
}

func (r *RabbitMQ) Close() error {
	if r == nil {
		return nil
	}
	if r.publishChannel != nil {
		_ = r.publishChannel.Close()
	}
	if r.consumerChannel != nil {
		_ = r.consumerChannel.Close()
	}
	if r.transferChannel != nil {
		_ = r.transferChannel.Close()
	}
	if r.conn != nil {
		return r.conn.Close()
	}
	return nil
}

func (r *RabbitMQ) PublishActionChanged(ctx context.Context, event *applicationinteraction.ActionChangedEvent) error {
	if event == nil {
		return nil
	}
	content, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return r.publishChannel.PublishWithContext(
		ctx,
		r.config.InteractionExchange,
		r.config.ActionChangedRouting,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    event.EventID,
			Timestamp:    time.Now(),
			Body:         content,
		},
	)
}

func videoPublishedHeaders(event *applicationvideo.PublishedEvent) amqp.Table {
	if event == nil {
		return amqp.Table{}
	}
	return amqp.Table{"video_id": event.VideoID}
}

func (r *RabbitMQ) PublishVideoPublished(ctx context.Context, event *applicationvideo.PublishedEvent) error {
	if event == nil {
		return nil
	}
	content, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return r.publishChannel.PublishWithContext(
		ctx,
		r.config.VideoExchange,
		r.config.VideoPublishedRouting,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    event.EventID,
			Timestamp:    time.Now(),
			Headers:      videoPublishedHeaders(event),
			Body:         content,
		},
	)
}

// PublishVideoPublishedConfirmed 发布 Outbox 负载；Confirm 与 Basic.Return 都通过才表示已路由。
func (r *RabbitMQ) PublishVideoPublishedConfirmed(ctx context.Context, payload []byte, eventID string) error {
	return r.publishVideoOutboxConfirmed(ctx, r.config.VideoPublishedRouting, payload, eventID)
}

func (r *RabbitMQ) PublishVideoDeletedConfirmed(ctx context.Context, payload []byte, eventID string) error {
	return r.publishVideoOutboxConfirmed(ctx, r.config.VideoDeletedRouting, payload, eventID)
}

func (r *RabbitMQ) publishVideoOutboxConfirmed(ctx context.Context, routing string, payload []byte, eventID string) error {
	if r == nil || r.conn == nil {
		return errors.New("rabbitmq is unavailable")
	}
	ch, err := r.conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := ch.Confirm(false); err != nil {
		return err
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	if err := ch.PublishWithContext(ctx, r.config.VideoExchange, routing, true, false, amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: eventID, Timestamp: time.Now(), Body: payload}); err != nil {
		return err
	}
	select {
	case returned := <-returns:
		return fmt.Errorf("video event unroutable: %d %s", returned.ReplyCode, returned.ReplyText)
	case confirmation := <-confirms:
		if !confirmation.Ack {
			return errors.New("video event publisher confirm nacked")
		}
		select {
		case returned := <-returns:
			return fmt.Errorf("video event unroutable: %d %s", returned.ReplyCode, returned.ReplyText)
		default:
			return nil
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *RabbitMQ) PublishViewEventRecorded(ctx context.Context, event *applicationexposure.ViewEventRecordedEvent) error {
	if event == nil {
		return nil
	}
	content, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return r.publishChannel.PublishWithContext(
		ctx,
		r.config.ExposureExchange,
		r.config.ViewEventRecordedRouting,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    event.EventID,
			Timestamp:    time.Now(),
			Body:         content,
		},
	)
}

func (r *RabbitMQ) ConsumeActionChanged(ctx context.Context, handler func(context.Context, *applicationinteraction.ActionChangedEvent) error) error {
	deliveries, err := r.consumerChannel.ConsumeWithContext(
		ctx,
		r.config.ActionChangedQueue,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	go func() {
		for delivery := range deliveries {
			start := time.Now()
			var event applicationinteraction.ActionChangedEvent
			if err := json.Unmarshal(delivery.Body, &event); err != nil {
				inframetrics.ObserveWorkerJob("mq_action_changed_decode", time.Since(start), err)
				_ = delivery.Nack(false, false)
				continue
			}
			if err := handler(ctx, &event); err != nil {
				inframetrics.ObserveWorkerJob("mq_action_changed_consume", time.Since(start), err)
				_ = delivery.Nack(false, true)
				continue
			}
			inframetrics.ObserveWorkerJob("mq_action_changed_consume", time.Since(start), nil)
			_ = delivery.Ack(false)
		}
	}()
	return nil
}

func (r *RabbitMQ) ConsumeVideoPublished(ctx context.Context, handler func(context.Context, *applicationvideo.PublishedEvent) error) error {
	return r.consumeVideoPublishedQueue(ctx, r.config.VideoPublishedQueue, handler)
}

func (r *RabbitMQ) ConsumeVideoDeleted(ctx context.Context, handler func(context.Context, *applicationvideo.DeletedEvent) error) error {
	deliveries, err := r.consumerChannel.ConsumeWithContext(ctx, r.config.VideoDeletedQueue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	go func() {
		for delivery := range deliveries {
			var event applicationvideo.DeletedEvent
			if err := json.Unmarshal(delivery.Body, &event); err != nil {
				_ = delivery.Nack(false, false)
				continue
			}
			if err := handler(ctx, &event); err != nil {
				_ = delivery.Nack(false, true)
				continue
			}
			_ = delivery.Ack(false)
		}
	}()
	return nil
}

func (r *RabbitMQ) ConsumeVideoPublishedForEmbedding(ctx context.Context, handler func(context.Context, *applicationvideo.PublishedEvent) error) error {
	return r.consumeEmbeddingQueue(ctx, handler)
}

func (r *RabbitMQ) consumeEmbeddingQueue(ctx context.Context, handler func(context.Context, *applicationvideo.PublishedEvent) error) error {
	deliveries, err := r.consumerChannel.ConsumeWithContext(ctx, r.config.VideoEmbeddingQueue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	go func() {
		for delivery := range deliveries {
			var event applicationvideo.PublishedEvent
			if err := json.Unmarshal(delivery.Body, &event); err != nil {
				r.moveEmbeddingToDLQ(ctx, delivery, err)
				continue
			}
			if err := handler(ctx, &event); err != nil {
				r.retryOrDeadLetterEmbedding(ctx, delivery, err)
				continue
			}
			_ = delivery.Ack(false)
		}
	}()
	return nil
}

func (r *RabbitMQ) consumeVideoPublishedQueue(ctx context.Context, queue string, handler func(context.Context, *applicationvideo.PublishedEvent) error) error {
	deliveries, err := r.consumerChannel.ConsumeWithContext(
		ctx,
		queue,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	go func() {
		for delivery := range deliveries {
			start := time.Now()
			var event applicationvideo.PublishedEvent
			if err := json.Unmarshal(delivery.Body, &event); err != nil {
				inframetrics.ObserveWorkerJob("mq_video_published_decode", time.Since(start), err)
				_ = delivery.Nack(false, false)
				continue
			}
			if err := handler(ctx, &event); err != nil {
				inframetrics.ObserveWorkerJob("mq_video_published_consume", time.Since(start), err)
				_ = delivery.Nack(false, true)
				continue
			}
			inframetrics.ObserveWorkerJob("mq_video_published_consume", time.Since(start), nil)
			_ = delivery.Ack(false)
		}
	}()
	return nil
}

func (r *RabbitMQ) ConsumeViewEventRecorded(ctx context.Context, handler func(context.Context, *applicationexposure.ViewEventRecordedEvent) error) error {
	deliveries, err := r.consumerChannel.ConsumeWithContext(
		ctx,
		r.config.ViewEventRecordedQueue,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	go func() {
		for delivery := range deliveries {
			start := time.Now()
			var event applicationexposure.ViewEventRecordedEvent
			if err := json.Unmarshal(delivery.Body, &event); err != nil {
				inframetrics.ObserveWorkerJob("mq_view_event_decode", time.Since(start), err)
				r.moveViewEventToDLQ(ctx, delivery)
				continue
			}
			if err := handler(ctx, &event); err != nil {
				inframetrics.ObserveWorkerJob("mq_view_event_consume", time.Since(start), err)
				if errors.Is(err, applicationexposure.ErrNonRetryableViewEvent) {
					r.moveViewEventToDLQ(ctx, delivery)
				} else {
					r.retryOrDeadLetterViewEvent(ctx, delivery)
				}
				continue
			}
			inframetrics.ObserveWorkerJob("mq_view_event_consume", time.Since(start), nil)
			inframetrics.ObserveExposureMessage("success")
			_ = delivery.Ack(false)
		}
	}()
	return nil
}

func (r *RabbitMQ) ensureTopology() error {
	if err := r.publishChannel.ExchangeDeclare(
		r.config.InteractionExchange,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(
		r.config.ActionChangedQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(
		r.config.ActionChangedQueue,
		r.config.ActionChangedRouting,
		r.config.InteractionExchange,
		false,
		nil,
	); err != nil {
		return err
	}
	if err := r.publishChannel.ExchangeDeclare(
		r.config.VideoExchange,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(r.config.VideoDeletedQueue, true, false, false, false, nil); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(r.config.VideoDeletedQueue, r.config.VideoDeletedRouting, r.config.VideoExchange, false, nil); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(
		r.config.VideoPublishedQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(
		r.config.VideoPublishedQueue,
		r.config.VideoPublishedRouting,
		r.config.VideoExchange,
		false,
		nil,
	); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(
		r.config.VideoEmbeddingQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(
		r.config.VideoEmbeddingQueue,
		r.config.VideoPublishedRouting,
		r.config.VideoExchange,
		false,
		nil,
	); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(r.config.VideoEmbeddingRetryQueue, true, false, false, false, amqp.Table{"x-message-ttl": int32(embeddingRetryDelayMs), "x-dead-letter-exchange": r.config.VideoExchange, "x-dead-letter-routing-key": r.config.VideoEmbeddingReturnRouting}); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(r.config.VideoEmbeddingRetryQueue, r.config.VideoEmbeddingRetryRouting, r.config.VideoExchange, false, nil); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(r.config.VideoEmbeddingQueue, r.config.VideoEmbeddingReturnRouting, r.config.VideoExchange, false, nil); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(r.config.VideoEmbeddingDLQ, true, false, false, false, nil); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(r.config.VideoEmbeddingDLQ, r.config.VideoEmbeddingDLQRouting, r.config.VideoExchange, false, nil); err != nil {
		return err
	}
	if err := r.publishChannel.ExchangeDeclare(
		r.config.ExposureExchange,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(
		r.config.ViewEventRecordedQueue,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(
		r.config.ViewEventRecordedQueue,
		r.config.ViewEventRecordedRouting,
		r.config.ExposureExchange,
		false,
		nil,
	); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(r.config.ViewEventRetryQueue, true, false, false, false, amqp.Table{"x-message-ttl": int32(viewEventRetryDelayMs), "x-dead-letter-exchange": r.config.ExposureExchange, "x-dead-letter-routing-key": r.config.ViewEventRecordedRouting}); err != nil {
		return err
	}
	if err := r.publishChannel.QueueBind(r.config.ViewEventRetryQueue, r.config.ViewEventRetryRouting, r.config.ExposureExchange, false, nil); err != nil {
		return err
	}
	if _, err := r.publishChannel.QueueDeclare(r.config.ViewEventDLQ, true, false, false, false, nil); err != nil {
		return err
	}
	return r.publishChannel.QueueBind(r.config.ViewEventDLQ, r.config.ViewEventDLQRouting, r.config.ExposureExchange, false, nil)
}

func normalizeRabbitMQConfig(cfg infraconfig.RabbitMQConfig) infraconfig.RabbitMQConfig {
	cfg.URL = strings.TrimSpace(cfg.URL)
	cfg.InteractionExchange = strings.TrimSpace(cfg.InteractionExchange)
	cfg.ActionChangedQueue = strings.TrimSpace(cfg.ActionChangedQueue)
	cfg.ActionChangedRouting = strings.TrimSpace(cfg.ActionChangedRouting)
	cfg.VideoDeletedQueue = strings.TrimSpace(cfg.VideoDeletedQueue)
	cfg.VideoDeletedRouting = strings.TrimSpace(cfg.VideoDeletedRouting)
	if cfg.InteractionExchange == "" {
		cfg.InteractionExchange = defaultInteractionExchange
	}
	if cfg.ActionChangedQueue == "" {
		cfg.ActionChangedQueue = defaultActionChangedQueue
	}
	if cfg.ActionChangedRouting == "" {
		cfg.ActionChangedRouting = defaultActionChangedRouting
	}
	if cfg.VideoExchange == "" {
		cfg.VideoExchange = defaultVideoExchange
	}
	if cfg.VideoPublishedQueue == "" {
		cfg.VideoPublishedQueue = defaultVideoPublishedQueue
	}
	if cfg.VideoDeletedQueue == "" {
		cfg.VideoDeletedQueue = defaultVideoDeletedQueue
	}
	cfg.VideoEmbeddingQueue = strings.TrimSpace(cfg.VideoEmbeddingQueue)
	if cfg.VideoEmbeddingQueue == "" {
		cfg.VideoEmbeddingQueue = defaultVideoEmbeddingQueue
	}
	if cfg.VideoEmbeddingRetryQueue == "" {
		cfg.VideoEmbeddingRetryQueue = defaultVideoEmbeddingRetryQueue
	}
	if cfg.VideoEmbeddingRetryRouting == "" {
		cfg.VideoEmbeddingRetryRouting = defaultVideoEmbeddingRetryRouting
	}
	if cfg.VideoEmbeddingDLQ == "" {
		cfg.VideoEmbeddingDLQ = defaultVideoEmbeddingDLQ
	}
	if cfg.VideoEmbeddingDLQRouting == "" {
		cfg.VideoEmbeddingDLQRouting = defaultVideoEmbeddingDLQRouting
	}
	if cfg.VideoEmbeddingReturnRouting == "" {
		cfg.VideoEmbeddingReturnRouting = defaultVideoEmbeddingReturnRouting
	}
	if cfg.VideoPublishedRouting == "" {
		cfg.VideoPublishedRouting = defaultVideoPublishedRouting
	}
	if cfg.VideoDeletedRouting == "" {
		cfg.VideoDeletedRouting = defaultVideoDeletedRouting
	}
	cfg.ExposureExchange = strings.TrimSpace(cfg.ExposureExchange)
	cfg.ViewEventRecordedQueue = strings.TrimSpace(cfg.ViewEventRecordedQueue)
	cfg.ViewEventRecordedRouting = strings.TrimSpace(cfg.ViewEventRecordedRouting)
	cfg.ViewEventRetryQueue = strings.TrimSpace(cfg.ViewEventRetryQueue)
	cfg.ViewEventRetryRouting = strings.TrimSpace(cfg.ViewEventRetryRouting)
	cfg.ViewEventDLQ = strings.TrimSpace(cfg.ViewEventDLQ)
	cfg.ViewEventDLQRouting = strings.TrimSpace(cfg.ViewEventDLQRouting)
	if cfg.ExposureExchange == "" {
		cfg.ExposureExchange = defaultExposureExchange
	}
	if cfg.ViewEventRecordedQueue == "" {
		cfg.ViewEventRecordedQueue = defaultViewEventRecordedQueue
	}
	if cfg.ViewEventRecordedRouting == "" {
		cfg.ViewEventRecordedRouting = defaultViewEventRecordedRouting
	}
	if cfg.ViewEventRetryQueue == "" {
		cfg.ViewEventRetryQueue = defaultViewEventRecordedRetryQueue
	}
	if cfg.ViewEventRetryRouting == "" {
		cfg.ViewEventRetryRouting = defaultViewEventRecordedRetryRouting
	}
	if cfg.ViewEventDLQ == "" {
		cfg.ViewEventDLQ = defaultViewEventRecordedDLQ
	}
	if cfg.ViewEventDLQRouting == "" {
		cfg.ViewEventDLQRouting = defaultViewEventRecordedDLQRouting
	}
	return cfg
}

func viewEventRetryCount(headers amqp.Table) int {
	if value, ok := headers[viewEventRetryCountHeader]; ok {
		switch count := value.(type) {
		case int32:
			return int(count)
		case int:
			return count
		case int64:
			return int(count)
		}
	}
	return 0
}

func nextViewEventFailureRoute(headers amqp.Table) (string, amqp.Table) {
	next := viewEventRetryCount(headers)
	cloned := amqp.Table{}
	for key, value := range headers {
		cloned[key] = value
	}
	if next >= maxViewEventRetries {
		return defaultViewEventRecordedDLQRouting, cloned
	}
	next++
	cloned[viewEventRetryCountHeader] = int32(next)
	return defaultViewEventRecordedRetryRouting, cloned
}

func embeddingRetryCount(headers amqp.Table) int {
	return viewEventRetryCount(amqp.Table{viewEventRetryCountHeader: headers[embeddingRetryCountHeader]})
}

func nextEmbeddingFailureRoute(headers amqp.Table) (string, amqp.Table) {
	cloned := amqp.Table{}
	for key, value := range headers {
		cloned[key] = value
	}
	if embeddingRetryCount(headers) >= maxEmbeddingRetries {
		return defaultVideoEmbeddingDLQRouting, cloned
	}
	cloned[embeddingRetryCountHeader] = int32(embeddingRetryCount(headers) + 1)
	return defaultVideoEmbeddingRetryRouting, cloned
}

func (r *RabbitMQ) retryOrDeadLetterEmbedding(ctx context.Context, delivery amqp.Delivery, cause error) {
	if isPermanentEmbeddingError(cause) {
		r.moveEmbeddingToDLQ(ctx, delivery, cause)
		return
	}
	routing, headers := nextEmbeddingFailureRoute(delivery.Headers)
	headers[embeddingFailureHeader] = cause.Error()
	if routing == defaultVideoEmbeddingDLQRouting {
		r.moveEmbeddingToDLQ(ctx, delivery, cause)
		return
	}
	if err := r.transferEmbedding(ctx, r.config.VideoEmbeddingRetryRouting, delivery, headers); err != nil {
		_ = delivery.Nack(false, true)
		return
	}
	_ = delivery.Ack(false)
}

func isPermanentEmbeddingError(err error) bool {
	return errors.Is(err, applicationembedding.ErrInvalidBGEResponse)
}

func (r *RabbitMQ) moveEmbeddingToDLQ(ctx context.Context, delivery amqp.Delivery, cause error) {
	headers := amqp.Table{}
	for key, value := range delivery.Headers {
		headers[key] = value
	}
	headers[embeddingFailureHeader] = cause.Error()
	headers["x-embedding-failed-at"] = time.Now().UTC().Format(time.RFC3339Nano)
	if err := r.transferEmbedding(ctx, r.config.VideoEmbeddingDLQRouting, delivery, headers); err != nil {
		_ = delivery.Nack(false, true)
		return
	}
	_ = delivery.Ack(false)
}

func (r *RabbitMQ) transferEmbedding(ctx context.Context, routing string, delivery amqp.Delivery, headers amqp.Table) error {
	r.transferMu.Lock()
	defer r.transferMu.Unlock()
	if err := r.transferChannel.PublishWithContext(ctx, r.config.VideoExchange, routing, true, false, amqp.Publishing{ContentType: delivery.ContentType, DeliveryMode: amqp.Persistent, MessageId: delivery.MessageId, Timestamp: time.Now(), Headers: headers, Body: delivery.Body}); err != nil {
		return err
	}
	select {
	case confirmation := <-r.transferConfirms:
		if !confirmation.Ack {
			return fmt.Errorf("embedding transfer was nacked")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *RabbitMQ) retryOrDeadLetterViewEvent(ctx context.Context, delivery amqp.Delivery) {
	routing, headers := nextViewEventFailureRoute(delivery.Headers)
	if routing == defaultViewEventRecordedDLQRouting {
		r.moveViewEventToDLQ(ctx, delivery)
		return
	}
	if err := r.transferViewEvent(ctx, r.config.ViewEventRetryRouting, delivery, headers); err != nil {
		_ = delivery.Nack(false, true)
		return
	}
	inframetrics.ObserveExposureMessage("retry")
	_ = delivery.Ack(false)
}

func (r *RabbitMQ) moveViewEventToDLQ(ctx context.Context, delivery amqp.Delivery) {
	if err := r.transferViewEvent(ctx, r.config.ViewEventDLQRouting, delivery, delivery.Headers); err != nil {
		_ = delivery.Nack(false, true)
		return
	}
	inframetrics.ObserveExposureMessage("dead_letter")
	_ = delivery.Ack(false)
}

func (r *RabbitMQ) transferViewEvent(ctx context.Context, routing string, delivery amqp.Delivery, headers amqp.Table) error {
	r.transferMu.Lock()
	defer r.transferMu.Unlock()
	if err := r.transferChannel.PublishWithContext(ctx, r.config.ExposureExchange, routing, true, false, amqp.Publishing{ContentType: delivery.ContentType, DeliveryMode: amqp.Persistent, MessageId: delivery.MessageId, Timestamp: time.Now(), Headers: headers, Body: delivery.Body}); err != nil {
		return err
	}
	select {
	case confirmation := <-r.transferConfirms:
		if !confirmation.Ack {
			return fmt.Errorf("view event transfer was nacked")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *RabbitMQ) MonitorExposureQueues(ctx context.Context, interval time.Duration) {
	if r == nil || interval <= 0 {
		return
	}
	observe := func() {
		r.transferMu.Lock()
		defer r.transferMu.Unlock()
		for label, queue := range map[string]string{"main": r.config.ViewEventRecordedQueue, "retry": r.config.ViewEventRetryQueue, "dlq": r.config.ViewEventDLQ} {
			state, err := r.transferChannel.QueueInspect(queue)
			if err == nil {
				inframetrics.SetExposureQueueMessages(label, state.Messages)
			}
		}
	}
	observe()
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				observe()
			}
		}
	}()
}
