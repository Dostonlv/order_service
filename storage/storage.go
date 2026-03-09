package storage

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"gitlab.com/swiftorder/order_service/swiftorder/order"
)

var ErrNotFound = errors.New("order not found")

type OrderItemInput struct {
	ProductID   string
	ProductName string
	UnitPrice   float64
	Quantity    int32
}

type StorageI interface {
	CloseDB()
	CacheI() CacheI
	OrderI() OrderI
	OutboxI() OutboxI
	BeginTx(ctx context.Context) (pgx.Tx, error)
}

type OutboxEvent struct {
	ID          string
	EventType   string
	AggregateID string
	Payload     []byte
	CreatedAt   string
}

type OutboxI interface {
	Insert(ctx context.Context, tx pgx.Tx, event OutboxEvent) error
	GetUnpublished(ctx context.Context, limit int) ([]OutboxEvent, error)
	MarkPublished(ctx context.Context, ids []string) error
	GetAndLock(ctx context.Context, tx pgx.Tx, limit int) ([]OutboxEvent, error)
	MarkPublishedTx(ctx context.Context, tx pgx.Tx, ids []string) error
}

type CacheI interface {
	Create(ctx context.Context, key string, obj interface{}, ttl time.Duration) error
	Get(ctx context.Context, key string, res interface{}) (bool, error)
	Delete(ctx context.Context, key string) error
}

type OrderI interface {
	GetByIdempotencyKey(ctx context.Context, userID, idempotencyKey string) (orderID string, found bool, err error)
	GetById(ctx context.Context, orderID string) (*order.Order, error)
	List(ctx context.Context, req *order.ListOrdersRequest) (*order.ListOrdersResponse, error)
	Create(ctx context.Context, userID string, idempotencyKey string, totalAmount float64, currency string, items []OrderItemInput) (*order.Order, error)
	UpdateStatus(ctx context.Context, orderID string, status string) error
	CancelOrder(ctx context.Context, req *order.CancelOrderRequest) error
}
