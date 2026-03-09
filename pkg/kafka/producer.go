package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"github.com/opentracing/opentracing-go"
	"gitlab.com/swiftorder/order_service/pkg/logger"
)

type Producer interface {
	PublishOrderPlaced(ctx context.Context, event OrderPlacedMessage) error
	PublishOrderCancelled(ctx context.Context, event OrderCancelledMessage) error
	Close() error
	Publish(topic string, payload []byte) error
}

type EventEnvelope struct {
	EventID     string      `json:"event_id"`
	EventType   string      `json:"event_type"`
	AggregateID string      `json:"aggregate_id"` // order_id
	UserID      string      `json:"user_id"`
	OccurredAt  string      `json:"occurred_at"` // ISO 8601
	TraceID     string      `json:"trace_id"`
	Payload     interface{} `json:"payload"`
}

type OrderPlacedMessage struct {
	OrderID     string      `json:"order_id"`
	UserID      string      `json:"user_id"`
	Items       []OrderItem `json:"items"`
	TotalAmount float64     `json:"total_amount"`
}

type OrderItem struct {
	ProductID   string  `json:"product_id"`
	ProductName string  `json:"product_name"`
	UnitPrice   float64 `json:"unit_price"`
	Quantity    int32   `json:"quantity"`
}

type OrderCancelledMessage struct {
	OrderID string  `json:"order_id"`
	UserID  string  `json:"user_id"`
	Reason  *string `json:"reason,omitempty"`
}

type producer struct {
	sarama sarama.SyncProducer
	log    logger.Logger
}

func NewProducer(brokers []string, log logger.Logger) (Producer, error) {
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Retry.Max = 3
	cfg.Producer.Retry.Backoff = 200 * time.Millisecond
	cfg.Net.DialTimeout = 10 * time.Second

	p, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("kafka: failed to create producer: %w", err)
	}

	return &producer{
		sarama: p,
		log:    log,
	}, nil
}

func (p *producer) PublishOrderPlaced(ctx context.Context, event OrderPlacedMessage) error {
	envelope := EventEnvelope{
		EventID:     uuid.New().String(),
		EventType:   EventTypeOrderPlaced,
		AggregateID: event.OrderID,
		UserID:      event.UserID,
		OccurredAt:  time.Now().UTC().Format(time.RFC3339),
		TraceID:     traceIDFromContext(ctx),
		Payload:     event,
	}
	return p.publish(ctx, TopicOrdersEvents, event.OrderID, envelope)
}

func (p *producer) PublishOrderCancelled(ctx context.Context, event OrderCancelledMessage) error {
	envelope := EventEnvelope{
		EventID:     uuid.New().String(),
		EventType:   EventTypeOrderCancelled,
		AggregateID: event.OrderID,
		UserID:      event.UserID,
		OccurredAt:  time.Now().UTC().Format(time.RFC3339),
		TraceID:     traceIDFromContext(ctx),
		Payload:     event,
	}
	return p.publish(ctx, TopicOrdersEvents, event.OrderID, envelope)
}

func (p *producer) publish(ctx context.Context, topic, key string, envelope EventEnvelope) error {
	span, _ := opentracing.StartSpanFromContext(ctx, "kafka.Publish")
	defer span.Finish()
	span.SetTag("kafka.topic", topic)
	span.SetTag("kafka.key", key)
	span.SetTag("event_type", envelope.EventType)

	payload, err := json.Marshal(envelope)
	if err != nil {
		return fmt.Errorf("kafka: marshal failed: %w", err)
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,

		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(payload),
	}

	partition, offset, err := p.sarama.SendMessage(msg)
	if err != nil {
		span.SetTag("error", true)
		return fmt.Errorf("kafka: send failed topic=%s: %w", topic, err)
	}

	p.log.Info("kafka: message published",
		logger.String("topic", topic),
		logger.String("event_type", envelope.EventType),
		logger.String("key", key),
		logger.Int32("partition", partition),
		logger.Int64("offset", offset),
	)
	return nil
}

func (p *producer) Close() error {
	return p.sarama.Close()
}
func (p *producer) Publish(topic string, payload []byte) error {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.ByteEncoder(payload),
	}
	partition, offset, err := p.sarama.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("kafka: send failed topic=%s: %w", topic, err)
	}
	p.log.Info("kafka: message published",
		logger.String("topic", topic),
		logger.Int32("partition", partition),
		logger.Int64("offset", offset),
	)
	return nil
}

func traceIDFromContext(ctx context.Context) string {
	span := opentracing.SpanFromContext(ctx)
	if span == nil {
		return ""
	}
	return fmt.Sprintf("%v", span.Context())
}
