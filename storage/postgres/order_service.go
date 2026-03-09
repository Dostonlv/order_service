package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"gitlab.com/swiftorder/order_service/pkg/kafka"
	"gitlab.com/swiftorder/order_service/storage"
	"gitlab.com/swiftorder/order_service/swiftorder/order"
)

type orderRepo struct {
	db     *Pool
	outbox storage.OutboxI
}

var _ storage.OrderI = (*orderRepo)(nil)

func NewOrderRepo(db *Pool, outbox storage.OutboxI) storage.OrderI {
	return &orderRepo{db: db, outbox: outbox}
}

func (s *orderRepo) GetByIdempotencyKey(ctx context.Context, userID, idempotencyKey string) (orderID string, found bool, err error) {
	var id string
	err = s.db.QueryRow(ctx,
		"SELECT id FROM orders WHERE user_id = $1 AND idempotency_key = $2",
		userID, idempotencyKey,
	).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("orderRepo.GetByIdempotencyKey: %w", err)
	}
	return id, true, nil
}

func (s *orderRepo) GetById(ctx context.Context, orderID string) (*order.Order, error) {
	var userID, statusStr, currency, createdAt, updatedAt string
	var cancellationReason *string
	var totalAmount float64
	err := s.db.QueryRow(ctx,
		`SELECT user_id::text, status::text, total_amount, currency, cancellation_reason,
		        created_at::text, updated_at::text
		 FROM orders WHERE id = $1`,
		orderID,
	).Scan(&userID, &statusStr, &totalAmount, &currency, &cancellationReason, &createdAt, &updatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("orderRepo.GetById: order %s: %w", orderID, storage.ErrNotFound)
		}
		return nil, fmt.Errorf("orderRepo.GetById: %w", err)
	}
	rows, err := s.db.Query(ctx,
		`SELECT id, product_id::text, product_name, unit_price, quantity, subtotal
		 FROM order_items WHERE order_id = $1`,
		orderID,
	)
	if err != nil {
		return nil, fmt.Errorf("orderRepo.GetById: %w", err)
	}
	defer rows.Close()
	var items []*order.OrderItem
	for rows.Next() {
		var id, productID, productName string
		var unitPrice, subtotal float64
		var quantity int32
		if err := rows.Scan(&id, &productID, &productName, &unitPrice, &quantity, &subtotal); err != nil {
			return nil, fmt.Errorf("orderRepo.GetById: %w", err)
		}
		items = append(items, &order.OrderItem{
			Id:          id,
			ProductId:   productID,
			ProductName: productName,
			UnitPrice:   unitPrice,
			Quantity:    quantity,
			Subtotal:    subtotal,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("orderRepo.GetById: %w", err)
	}
	return &order.Order{
		Id:                 orderID,
		UserId:             userID,
		Status:             orderStatusFromDB(statusStr),
		Items:              items,
		TotalAmount:        totalAmount,
		Currency:           currency,
		CancellationReason: cancellationReason,
		CreatedAt:          createdAt,
		UpdatedAt:          updatedAt,
	}, nil
}

func (s *orderRepo) UpdateStatus(ctx context.Context, orderID string, status string) error {
	result, err := s.db.Exec(ctx, `UPDATE orders SET status = $2, updated_at = now() WHERE id = $1`, orderID, status)
	if err != nil {
		return fmt.Errorf("orderRepo.UpdateStatus: %w", err)
	}
	if result.RowsAffected() == 0 {
		return fmt.Errorf("orderRepo.UpdateStatus: order %s: %w", orderID, storage.ErrNotFound)
	}
	return nil
}

func (s *orderRepo) CancelOrder(ctx context.Context, req *order.CancelOrderRequest) error {
	if req == nil || req.GetOrderId() == "" {
		return fmt.Errorf("orderRepo.CancelOrder: order_id is required")
	}
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("orderRepo.CancelOrder: %w", err)
	}
	defer tx.Rollback(ctx)

	result, err := tx.Exec(ctx,
		`UPDATE orders SET status = 'cancelled', cancellation_reason = $2, updated_at = now() WHERE id = $1`,
		req.GetOrderId(), req.GetReason(),
	)
	if err != nil {
		return fmt.Errorf("orderRepo.CancelOrder: update: %w", err)
	}
	if result.RowsAffected() == 0 {
		return fmt.Errorf("orderRepo.CancelOrder: order %s: %w", req.GetOrderId(), storage.ErrNotFound)
	}

	cancelEnvelope := kafka.EventEnvelope{
		EventID:     uuid.New().String(),
		EventType:   kafka.EventTypeOrderCancelled,
		AggregateID: req.GetOrderId(),
		UserID:      req.GetUserId(),
		OccurredAt:  time.Now().UTC().Format(time.RFC3339),
		Payload: map[string]interface{}{
			"order_id": req.GetOrderId(),
			"user_id":  req.GetUserId(),
			"reason":   req.GetReason(),
		},
	}
	eventPayload, _ := json.Marshal(cancelEnvelope)
	if err = s.outbox.Insert(ctx, tx, storage.OutboxEvent{
		EventType:   kafka.EventTypeOrderCancelled,
		AggregateID: req.GetOrderId(),
		Payload:     eventPayload,
	}); err != nil {
		return fmt.Errorf("orderRepo.CancelOrder: outbox: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("orderRepo.CancelOrder: commit: %w", err)
	}
	return nil
}

func orderStatusFromDB(s string) order.OrderStatus {
	switch s {
	case "pending":
		return order.OrderStatus_ORDER_STATUS_PENDING
	case "confirmed":
		return order.OrderStatus_ORDER_STATUS_CONFIRMED
	case "cancelled":
		return order.OrderStatus_ORDER_STATUS_CANCELLED
	case "failed":
		return order.OrderStatus_ORDER_STATUS_FAILED
	case "shipped":
		return order.OrderStatus_ORDER_STATUS_SHIPPED
	case "delivered":
		return order.OrderStatus_ORDER_STATUS_DELIVERED
	default:
		return order.OrderStatus_ORDER_STATUS_UNSPECIFIED
	}
}

func orderStatusToDB(st order.OrderStatus) string {
	switch st {
	case order.OrderStatus_ORDER_STATUS_PENDING:
		return "pending"
	case order.OrderStatus_ORDER_STATUS_CONFIRMED:
		return "confirmed"
	case order.OrderStatus_ORDER_STATUS_CANCELLED:
		return "cancelled"
	case order.OrderStatus_ORDER_STATUS_FAILED:
		return "failed"
	case order.OrderStatus_ORDER_STATUS_SHIPPED:
		return "shipped"
	case order.OrderStatus_ORDER_STATUS_DELIVERED:
		return "delivered"
	default:
		return ""
	}
}

func (s *orderRepo) List(ctx context.Context, req *order.ListOrdersRequest) (*order.ListOrdersResponse, error) {
	if req == nil {
		return &order.ListOrdersResponse{Orders: nil, Total: 0, Page: 0, PageSize: 0}, nil
	}
	userID := req.GetUserId()
	if userID == "" {
		return &order.ListOrdersResponse{Orders: nil, Total: 0, Page: req.GetPage(), PageSize: req.GetPageSize()}, nil
	}
	page := req.GetPage()
	pageSize := req.GetPageSize()
	offset := (page - 1) * pageSize

	orderDir := "DESC"
	if req.GetSortOrder() == order.SortOrder_SORT_ORDER_ASC {
		orderDir = "ASC"
	}

	baseQuery := `SELECT id::text, user_id::text, status::text, total_amount, currency,
		cancellation_reason, created_at::text, updated_at::text,
		COUNT(*) OVER() AS total
		FROM orders WHERE user_id = $1`
	args := []interface{}{userID}
	argNum := 2
	if st := req.GetStatusFilter(); st != order.OrderStatus_ORDER_STATUS_UNSPECIFIED {
		baseQuery += fmt.Sprintf(" AND status = $%d", argNum)
		args = append(args, orderStatusToDB(st))
		argNum++
	}
	baseQuery += fmt.Sprintf(" ORDER BY created_at %s LIMIT $%d OFFSET $%d", orderDir, argNum, argNum+1)
	args = append(args, pageSize, offset)

	rows, err := s.db.Query(ctx, baseQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("orderRepo.List: %w", err)
	}
	defer rows.Close()

	var orders []*order.Order
	var orderIDs []string
	var total int32
	for rows.Next() {
		var id, uid, statusStr, currency, createdAt, updatedAt string
		var cancellationReason *string
		var totalAmount float64
		var totalCount int32
		if err := rows.Scan(&id, &uid, &statusStr, &totalAmount, &currency, &cancellationReason, &createdAt, &updatedAt, &totalCount); err != nil {
			return nil, fmt.Errorf("orderRepo.List: scan: %w", err)
		}
		total = totalCount
		orderIDs = append(orderIDs, id)
		orders = append(orders, &order.Order{
			Id:                 id,
			UserId:             uid,
			Status:             orderStatusFromDB(statusStr),
			TotalAmount:        totalAmount,
			Currency:           currency,
			CancellationReason: cancellationReason,
			CreatedAt:          createdAt,
			UpdatedAt:          updatedAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("orderRepo.List: %w", err)
	}

	if len(orderIDs) > 0 {
		itemRows, err := s.db.Query(ctx,
			`SELECT order_id::text, id, product_id::text, product_name, unit_price, quantity, subtotal
			 FROM order_items WHERE order_id::text = ANY($1)`,
			orderIDs,
		)
		if err != nil {
			return nil, fmt.Errorf("orderRepo.List: batch items: %w", err)
		}
		defer itemRows.Close()

		itemsByOrder := make(map[string][]*order.OrderItem, len(orderIDs))
		for itemRows.Next() {
			var orderID, itemID, productID, productName string
			var unitPrice, subtotal float64
			var quantity int32
			if err := itemRows.Scan(&orderID, &itemID, &productID, &productName, &unitPrice, &quantity, &subtotal); err != nil {
				return nil, fmt.Errorf("orderRepo.List: item scan: %w", err)
			}
			itemsByOrder[orderID] = append(itemsByOrder[orderID], &order.OrderItem{
				Id:          itemID,
				ProductId:   productID,
				ProductName: productName,
				UnitPrice:   unitPrice,
				Quantity:    quantity,
				Subtotal:    subtotal,
			})
		}
		if err := itemRows.Err(); err != nil {
			return nil, fmt.Errorf("orderRepo.List: item rows: %w", err)
		}

		for _, o := range orders {
			o.Items = itemsByOrder[o.Id]
		}
	}

	return &order.ListOrdersResponse{
		Orders:   orders,
		Total:    total,
		Page:     page,
		PageSize: pageSize,
	}, nil
}

func (s *orderRepo) Create(ctx context.Context, userID string, idempotencyKey string, totalAmount float64, currency string, items []storage.OrderItemInput) (*order.Order, error) {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("orderRepo.Create: %w", err)
	}
	defer tx.Rollback(ctx)

	if currency == "" {
		currency = "UZS"
	}

	var orderID, statusStr, createdAt, updatedAt string
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (user_id, total_amount, idempotency_key, currency)
		 VALUES ($1, $2, $3, $4)
		 RETURNING id::text, status::text, created_at::text, updated_at::text`,
		userID, totalAmount, idempotencyKey, currency,
	).Scan(&orderID, &statusStr, &createdAt, &updatedAt)
	if err != nil {
		return nil, fmt.Errorf("orderRepo.Create: %w", err)
	}

	orderItems := make([]*order.OrderItem, 0, len(items))
	for _, it := range items {
		subtotal := it.UnitPrice * float64(it.Quantity)
		var itemID string
		err = tx.QueryRow(ctx,
			`INSERT INTO order_items (order_id, product_id, quantity, unit_price, product_name, subtotal)
			 VALUES ($1, $2, $3, $4, $5, $6)
			 RETURNING id::text`,
			orderID, it.ProductID, it.Quantity, it.UnitPrice, it.ProductName, subtotal,
		).Scan(&itemID)
		if err != nil {
			return nil, fmt.Errorf("orderRepo.Create: %w", err)
		}
		orderItems = append(orderItems, &order.OrderItem{
			Id:          itemID,
			ProductId:   it.ProductID,
			ProductName: it.ProductName,
			UnitPrice:   it.UnitPrice,
			Quantity:    it.Quantity,
			Subtotal:    subtotal,
		})
	}

	itemsPayload := make([]map[string]interface{}, 0, len(items))
	for _, it := range items {
		itemsPayload = append(itemsPayload, map[string]interface{}{
			"product_id":   it.ProductID,
			"product_name": it.ProductName,
			"unit_price":   it.UnitPrice,
			"quantity":     it.Quantity,
		})
	}
	envelope := kafka.EventEnvelope{
		EventID:     uuid.New().String(),
		EventType:   kafka.EventTypeOrderPlaced,
		AggregateID: orderID,
		UserID:      userID,
		OccurredAt:  time.Now().UTC().Format(time.RFC3339),
		Payload: map[string]interface{}{
			"order_id":     orderID,
			"user_id":      userID,
			"total_amount": totalAmount,
			"currency":     currency,
			"items":        itemsPayload,
		},
	}
	eventPayload, _ := json.Marshal(envelope)
	if err = s.outbox.Insert(ctx, tx, storage.OutboxEvent{
		EventType:   kafka.EventTypeOrderPlaced,
		AggregateID: orderID,
		Payload:     eventPayload,
	}); err != nil {
		return nil, fmt.Errorf("orderRepo.Create: %w", err)
	}

	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("orderRepo.Create: %w", err)
	}

	return &order.Order{
		Id:          orderID,
		UserId:      userID,
		Status:      orderStatusFromDB(statusStr),
		Items:       orderItems,
		TotalAmount: totalAmount,
		Currency:    currency,
		CreatedAt:   createdAt,
		UpdatedAt:   updatedAt,
	}, nil
}
