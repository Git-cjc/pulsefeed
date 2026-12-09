package applicationexposure

import (
	"context"
	"errors"
	domainexposure "github.com/Git-cjc/pulsefeed/internal/domain/exposure"
)

var ErrSaveExposureFailed = errors.New("failed to save exposure")

type Service struct {
	repo      domainexposure.Repository
	publisher ViewEventPublisher
}

type RecordViewEventResult struct {
	Event    *domainexposure.ViewEvent
	Exposure *domainexposure.Exposure
	Created  bool
}

// ViewEventPublisher 投递观看行为事件，推荐画像 worker 基于该事件更新用户向量。
type ViewEventPublisher interface {
	PublishViewEventRecorded(ctx context.Context, event *ViewEventRecordedEvent) error
}

type Option func(*Service)

func New(repo domainexposure.Repository, options ...Option) *Service {
	service := &Service{repo: repo}
	for _, option := range options {
		option(service)
	}
	return service
}

// WithViewEventPublisher 为曝光服务启用观看行为事件发布。
func WithViewEventPublisher(publisher ViewEventPublisher) Option {
	return func(s *Service) {
		s.publisher = publisher
	}
}

// RecordViewEvent 写入观看行为，并在 exposed 事件时同步维护曝光聚合索引。
func (s *Service) RecordViewEvent(ctx context.Context, input domainexposure.CreateInput) (*RecordViewEventResult, error) {
	event, err := domainexposure.NewViewEventWithInput(input)
	if err != nil {
		return nil, err
	}

	savedEvent, exposure, created, err := s.repo.SaveViewEvent(ctx, event)
	if err != nil {
		if errors.Is(err, domainexposure.ErrVideoNotFound) || errors.Is(err, domainexposure.ErrEventIDConflict) {
			return nil, err
		}
		return nil, ErrSaveExposureFailed
	}
	if created {
		s.publishViewEventRecorded(ctx, savedEvent, exposure)
	}

	return &RecordViewEventResult{
		Event:    savedEvent,
		Exposure: exposure,
		Created:  created,
	}, nil
}

func (s *Service) publishViewEventRecorded(ctx context.Context, event *domainexposure.ViewEvent, exposure *domainexposure.Exposure) {
	if s.publisher == nil {
		return
	}
	message := NewViewEventRecordedEvent(event, exposure)
	if message == nil {
		return
	}
	_ = s.publisher.PublishViewEventRecorded(ctx, message)
}
