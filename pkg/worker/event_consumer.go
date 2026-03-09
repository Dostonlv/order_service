package worker

import (
	"context"
	"encoding/json"
	"fmt"

	"gitlab.com/swiftorder/order_service/pkg/logger"
	"gitlab.com/swiftorder/order_service/storage"
)

type eventEnvelope struct {
	EventID     string          `json:"event_id"`
	EventType   string          `json:"event_type"`
	AggregateID string          `json:"aggregate_id"` // order_id
	UserID      string          `json:"user_id"`
	OccurredAt  string          `json:"occurred_at"`
	TraceID     string          `json:"trace_id"`
	Payload     json.RawMessage `json:"payload"`
}

type EventConsumer struct {
	storage storage.StorageI
	log     logger.Logger
}

func NewEventConsumer(storage storage.StorageI, log logger.Logger) *EventConsumer {
	return &EventConsumer{
		storage: storage,
		log:     log,
	}
}

func (e *EventConsumer) Handle(ctx context.Context, topic string, payload []byte) error {
	var envelope eventEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return fmt.Errorf("eventConsumer.Handle: unmarshal envelope: %w", err)
	}

	e.log.Info("event received",
		logger.String("event_type", envelope.EventType),
		logger.String("order_id", envelope.AggregateID),
	)

	switch envelope.EventType {
	case "inventory.reservation_failed":
		return e.onInventoryReservationFailed(ctx, envelope)

	case "payment.succeeded":
		return e.onPaymentSucceeded(ctx, envelope)
	case "payment.failed":
		return e.onPaymentFailed(ctx, envelope)
	case "payment.refunded":
		return e.onPaymentRefunded(ctx, envelope)

	default:
		e.log.Info("eventConsumer: unknown event type, skipping",
			logger.String("event_type", envelope.EventType),
		)
		return nil
	}
}


func (e *EventConsumer) onPaymentSucceeded(ctx context.Context, envelope eventEnvelope) error {
	if err := e.storage.OrderI().UpdateStatus(ctx, envelope.AggregateID, "confirmed"); err != nil {
		return fmt.Errorf("onPaymentSucceeded: %w", err)
	}
	e.log.Info("order confirmed",
		logger.String("order_id", envelope.AggregateID),
	)
	return nil
}

func (e *EventConsumer) onPaymentFailed(ctx context.Context, envelope eventEnvelope) error {
	if err := e.storage.OrderI().UpdateStatus(ctx, envelope.AggregateID, "failed"); err != nil {
		return fmt.Errorf("onPaymentFailed: %w", err)
	}
	e.log.Info("order failed (payment)",
		logger.String("order_id", envelope.AggregateID),
	)
	return nil
}

func (e *EventConsumer) onInventoryReservationFailed(ctx context.Context, envelope eventEnvelope) error {
	if err := e.storage.OrderI().UpdateStatus(ctx, envelope.AggregateID, "failed"); err != nil {
		return fmt.Errorf("onInventoryReservationFailed: %w", err)
	}
	e.log.Info("order failed (inventory)",
		logger.String("order_id", envelope.AggregateID),
	)
	return nil
}

func (e *EventConsumer) onPaymentRefunded(ctx context.Context, envelope eventEnvelope) error {
	if err := e.storage.OrderI().UpdateStatus(ctx, envelope.AggregateID, "cancelled"); err != nil {
		return fmt.Errorf("onPaymentRefunded: %w", err)
	}
	e.log.Info("order cancelled (payment refunded)",
		logger.String("order_id", envelope.AggregateID),
	)
	return nil
}