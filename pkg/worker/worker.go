package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gitlab.com/swiftorder/order_service/pkg/kafka"
	"gitlab.com/swiftorder/order_service/pkg/logger"
	"gitlab.com/swiftorder/order_service/storage"
)

const (
	workerInterval = 2 * time.Second
	batchSize      = 100
)

type OutboxWorker struct {
	storage storage.StorageI
	kafka   kafka.Producer
	logger  logger.Logger
}

func NewOutboxWorker(storage storage.StorageI, kafka kafka.Producer, log logger.Logger) *OutboxWorker {
	return &OutboxWorker{
		storage: storage,
		kafka:   kafka,
		logger:  log,
	}
}

func (w *OutboxWorker) Run(ctx context.Context) {
	w.logger.Info("outbox worker started")

	ticker := time.NewTicker(workerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("outbox worker stopped")
			return
		case <-ticker.C:
			if err := w.process(ctx); err != nil {
				w.logger.Error("outbox worker: process failed", logger.Error(err))
			}
		}
	}
}

func (w *OutboxWorker) process(ctx context.Context) error {
	tx, err := w.storage.BeginTx(ctx)
	if err != nil {
		return fmt.Errorf("outbox worker: begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	events, err := w.storage.OutboxI().GetAndLock(ctx, tx, batchSize)
	if err != nil {
		return fmt.Errorf("outbox worker: get and lock: %w", err)
	}
	if len(events) == 0 {
		return nil
	}

	w.logger.Info("outbox worker: processing events", logger.Int("count", len(events)))

	publishedIDs := make([]string, 0, len(events))
	for _, e := range events {
		topic := topicFromEventType(e.EventType)
		if topic == "" {
			w.logger.Error("outbox worker: unknown event type, skipping",
				logger.String("event_id", e.ID),
				logger.String("event_type", e.EventType),
			)
			continue
		}

		if !json.Valid(e.Payload) {
			w.logger.Error("outbox worker: invalid payload JSON, skipping",
				logger.String("event_id", e.ID),
				logger.String("event_type", e.EventType),
			)
			continue
		}

		if err := w.kafka.Publish(topic, e.Payload); err != nil {
			w.logger.Error("outbox worker: kafka publish failed",
				logger.String("event_id", e.ID),
				logger.String("event_type", e.EventType),
				logger.String("topic", topic),
				logger.Error(err),
			)
			continue
		}

		w.logger.Info("outbox worker: event published",
			logger.String("event_id", e.ID),
			logger.String("event_type", e.EventType),
			logger.String("topic", topic),
		)
		publishedIDs = append(publishedIDs, e.ID)
	}

	if len(publishedIDs) == 0 {
		return nil
	}
	if err := w.storage.OutboxI().MarkPublishedTx(ctx, tx, publishedIDs); err != nil {
		return fmt.Errorf("outbox worker: mark published: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("outbox worker: commit: %w", err)
	}

	w.logger.Info("outbox worker: batch done",
		logger.Int("published", len(publishedIDs)),
		logger.Int("failed", len(events)-len(publishedIDs)),
	)
	return nil
}

func topicFromEventType(eventType string) string {
	switch eventType {
	case kafka.EventTypeOrderPlaced, kafka.EventTypeOrderCancelled:
		return kafka.TopicOrdersEvents
	default:
		return ""
	}
}