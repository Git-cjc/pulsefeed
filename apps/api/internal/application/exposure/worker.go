package applicationexposure

import (
	"context"
	"errors"
	domainexposure "github.com/Git-cjc/pulsefeed/internal/domain/exposure"
	inframetrics "github.com/Git-cjc/pulsefeed/internal/infra/metrics"
	"strings"
	"sync/atomic"
	"time"
)

var ErrNonRetryableViewEvent = errors.New("non-retryable view event recorded event")
var errTestViewEventFailure = errors.New("test view event failure")

// ViewEventRecordedConsumer 订阅已落库的观看行为事件。
type ViewEventRecordedConsumer interface {
	ConsumeViewEventRecorded(ctx context.Context, handler func(context.Context, *ViewEventRecordedEvent) error) error
}

// ViewEventWorker 消费已落库事件。推荐读取路径直接使用持久化的曝光事实，
// 因此此处只校验和记录消费指标，避免重复写入造成曝光计数被重复累加。
type ViewEventWorker struct {
	consumer     ViewEventRecordedConsumer
	testFailures atomic.Int32
}

type WorkerOption func(*ViewEventWorker)

// WithTestFailures is only wired by the worker test environment to exercise retry handling.
func WithTestFailures(count int) WorkerOption {
	return func(worker *ViewEventWorker) {
		if count > 0 {
			worker.testFailures.Store(int32(count))
		}
	}
}

func NewViewEventWorker(consumer ViewEventRecordedConsumer, options ...WorkerOption) *ViewEventWorker {
	worker := &ViewEventWorker{consumer: consumer}
	for _, option := range options {
		option(worker)
	}
	return worker
}

func (w *ViewEventWorker) Start(ctx context.Context) error {
	if w == nil || w.consumer == nil {
		return nil
	}
	return w.consumer.ConsumeViewEventRecorded(ctx, w.HandleViewEventRecorded)
}

// HandleViewEventRecorded 保持幂等：事件在发布前已写入数据库，消费者不再落库。
// 对字段无效但能反序列化的消息记录失败指标后返回 nil，使 MQ ACK，避免无限重试。
func (w *ViewEventWorker) HandleViewEventRecorded(_ context.Context, event *ViewEventRecordedEvent) (err error) {
	start := time.Now()
	defer func() {
		inframetrics.ObserveWorkerJob("view_event_recorded", time.Since(start), err)
	}()

	if err = validateViewEventRecorded(event); err != nil {
		return ErrNonRetryableViewEvent
	}
	if w != nil && w.consumeTestFailure() {
		return errTestViewEventFailure
	}
	return nil
}

func (w *ViewEventWorker) consumeTestFailure() bool {
	for {
		remaining := w.testFailures.Load()
		if remaining <= 0 {
			return false
		}
		if w.testFailures.CompareAndSwap(remaining, remaining-1) {
			return true
		}
	}
}

func validateViewEventRecorded(event *ViewEventRecordedEvent) error {
	if event == nil || event.ViewEventID <= 0 || strings.TrimSpace(event.EventID) == "" {
		return ErrNonRetryableViewEvent
	}
	_, err := domainexposure.NewViewEvent(
		event.UserID,
		event.VideoID,
		event.Scene,
		event.RequestID,
		event.EventType,
		event.WatchMs,
		event.Completed,
	)
	return err
}
