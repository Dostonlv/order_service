package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"gitlab.com/swiftorder/order_service/pkg/logger"
)

type MessageHandler func(ctx context.Context, topic string, payload []byte) error

type Consumer interface {
	Start(ctx context.Context) error
	Close() error
}

type consumer struct {
	group   sarama.ConsumerGroup
	topics  []string
	handler MessageHandler
	log     logger.Logger
}

type ConsumerConfig struct {
	Brokers        []string
	GroupID        string
	Topics         []string
	InitialOffset  int64
	RetryMax       int
	RetryBackoff   time.Duration
	ReconnectDelay time.Duration
}

func DefaultConsumerConfig(brokers []string, groupID string, topics []string) ConsumerConfig {
	return ConsumerConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topics:         topics,
		InitialOffset:  sarama.OffsetNewest,
		RetryMax:       3,
		RetryBackoff:   time.Second,
		ReconnectDelay: 5 * time.Second,
	}
}

func NewConsumer(cfg ConsumerConfig, handler MessageHandler, log logger.Logger) (Consumer, error) {
	saramaCfg := sarama.NewConfig()
	saramaCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}

	saramaCfg.Consumer.Offsets.Initial = cfg.InitialOffset
	saramaCfg.Consumer.Offsets.AutoCommit.Enable = false
	saramaCfg.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	saramaCfg.Consumer.Group.Session.Timeout = 10 * time.Second
	group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.GroupID, saramaCfg)
	if err != nil {
		return nil, fmt.Errorf("kafka.NewConsumer: %w", err)
	}

	return &consumer{
		group:   group,
		topics:  cfg.Topics,
		handler: handler,
		log:     log,
	}, nil
}

func (c *consumer) Start(ctx context.Context) error {
	c.log.Info("kafka consumer started",
		logger.Any("topics", c.topics),
	)

	handler := &consumerGroupHandler{
		handler:      c.handler,
		log:          c.log,
		retryMax:     3,
		retryBackoff: time.Second,
	}

	for {
		select {
		case <-ctx.Done():
			c.log.Info("kafka consumer stopped")
			return nil
		default:
		}

		
		if err := c.group.Consume(ctx, c.topics, handler); err != nil {
			c.log.Error("kafka consumer: consume error",
				logger.Error(err),
			)

			select {
			case <-ctx.Done():
				return nil
			case <-time.After(5 * time.Second):
				c.log.Info("kafka consumer: reconnecting...")
			}
		}
	}
}

func (c *consumer) Close() error {
	c.log.Info("kafka consumer closing...")
	if err := c.group.Close(); err != nil {
		return fmt.Errorf("kafka.Consumer.Close: %w", err)
	}
	c.log.Info("kafka consumer closed")
	return nil
}

type consumerGroupHandler struct {
	handler      MessageHandler
	log          logger.Logger
	retryMax     int
	retryBackoff time.Duration
}

func (h *consumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.log.Info("kafka consumer: session started",
		logger.Any("claims", session.Claims()),
	)
	return nil
}

func (h *consumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.log.Info("kafka consumer: session ended")
	return nil
}
func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	h.log.Info("kafka consumer: consuming partition",
		logger.String("topic", claim.Topic()),
		logger.Int32("partition", claim.Partition()),
		logger.Int64("initial_offset", claim.InitialOffset()),
	)

	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				h.log.Info("kafka consumer: message channel closed",
					logger.String("topic", claim.Topic()),
					logger.Int32("partition", claim.Partition()),
				)
				return nil
			}

			h.processMessage(session, msg)

		case <-session.Context().Done():
			return nil
		}
	}
}

func (h *consumerGroupHandler) processMessage(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	h.log.Info("kafka consumer: message received",
		logger.String("topic", msg.Topic),
		logger.Int32("partition", msg.Partition),
		logger.Int64("offset", msg.Offset),
	)

	var lastErr error

	for attempt := 1; attempt <= h.retryMax; attempt++ {
		err := h.handler(session.Context(), msg.Topic, msg.Value)
		if err == nil {
			session.MarkMessage(msg, "")
			h.log.Info("kafka consumer: message processed",
				logger.String("topic", msg.Topic),
				logger.Int64("offset", msg.Offset),
			)
			return
		}

		lastErr = err
		h.log.Error("kafka consumer: handler failed",
			logger.String("topic", msg.Topic),
			logger.Int64("offset", msg.Offset),
			logger.Int("attempt", attempt),
			logger.Int("max_attempts", h.retryMax),
			logger.Error(err),
		)

		if attempt < h.retryMax {
			backoff := h.retryBackoff * time.Duration(attempt)
			select {
			case <-session.Context().Done():
				return
			case <-time.After(backoff):
			}
		}
	}

	// Barcha retry tugadi — skip qil
	// TODO: dead letter topic ga yoz
	h.log.Error("kafka consumer: message skipped after all retries",
		logger.String("topic", msg.Topic),
		logger.Int64("offset", msg.Offset),
		logger.Int("retries", h.retryMax),
		logger.Error(lastErr),
	)

	// Skip bo'lsa ham offset commit — qayta consume qilinmasin
	session.MarkMessage(msg, "")
}
