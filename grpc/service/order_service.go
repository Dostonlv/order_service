package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/opentracing/opentracing-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"gitlab.com/swiftorder/order_service/config"
	grpcclient "gitlab.com/swiftorder/order_service/grpc/grpc_client"
	"gitlab.com/swiftorder/order_service/pkg/kafka"
	"gitlab.com/swiftorder/order_service/pkg/logger"
	"gitlab.com/swiftorder/order_service/storage"
	"gitlab.com/swiftorder/order_service/swiftorder/cart"
	"gitlab.com/swiftorder/order_service/swiftorder/inventory"
	"gitlab.com/swiftorder/order_service/swiftorder/order"
)

const idempotencyCacheTTL = 24 * time.Hour

type OrderService struct {
	storage       storage.StorageI
	logger        logger.ErrorLogger
	grpcClient    grpcclient.GrpcClientI
	kafkaProducer kafka.Producer
}

func NewOrderService(cfg config.Config, storage storage.StorageI, log logger.ErrorLogger, grpcClient grpcclient.GrpcClientI, kafkaProducer kafka.Producer) *OrderService {
	return &OrderService{
		storage:       storage,
		logger:        log,
		grpcClient:    grpcClient,
		kafkaProducer: kafkaProducer,
	}
}

func (o *OrderService) PlaceOrder(ctx context.Context, req *order.PlaceOrderRequest) (*order.PlaceOrderResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	if req.GetIdempotencyKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	span, ctx := opentracing.StartSpanFromContext(ctx, "PlaceOrder")
	defer span.Finish()
	span.SetTag("user_id", req.GetUserId())
	span.SetTag("idempotency_key", req.GetIdempotencyKey())

	key := fmt.Sprintf("idempotency:%s:%s", req.GetUserId(), req.GetIdempotencyKey())
	var cached string
	found, err := o.storage.CacheI().Get(ctx, key, &cached)
	if err != nil {
		o.logger.Error("PlaceOrder: cache get failed", logger.String("user_id", req.GetUserId()), logger.String("idempotency_key", req.GetIdempotencyKey()), logger.Error(err))
		span.SetTag("error", true)
		span.LogKV("event", "error", "message", err.Error())
		return nil, fmt.Errorf("PlaceOrder: %w", err)
	}
	if found {
		ord, err := o.storage.OrderI().GetById(ctx, cached)
		if err != nil {
			o.logger.Error("PlaceOrder: get order failed", logger.String("order_id", cached), logger.Error(err))
			span.SetTag("error", true)
			span.LogKV("event", "error", "message", err.Error())
			if errors.Is(err, storage.ErrNotFound) {
				return nil, status.Error(codes.NotFound, "order not found")
			}
			return nil, fmt.Errorf("PlaceOrder: %w", err)
		}
		return &order.PlaceOrderResponse{Order: ord}, nil
	}
	ordID, found, err := o.storage.OrderI().GetByIdempotencyKey(ctx, req.GetUserId(), req.GetIdempotencyKey())
	if err != nil {
		o.logger.Error("PlaceOrder: get by idempotency key failed", logger.String("user_id", req.GetUserId()), logger.String("idempotency_key", req.GetIdempotencyKey()), logger.Error(err))
		span.SetTag("error", true)
		span.LogKV("event", "error", "message", err.Error())
		return nil, fmt.Errorf("PlaceOrder: %w", err)
	}
	if found {
		_ = o.storage.CacheI().Create(ctx, key, ordID, idempotencyCacheTTL)
		ord, err := o.storage.OrderI().GetById(ctx, ordID)
		if err != nil {
			o.logger.Error("PlaceOrder: get order failed", logger.String("order_id", ordID), logger.Error(err))
			span.SetTag("error", true)
			span.LogKV("event", "error", "message", err.Error())
			if errors.Is(err, storage.ErrNotFound) {
				return nil, status.Error(codes.NotFound, "order not found")
			}
			return nil, fmt.Errorf("PlaceOrder: %w", err)
		}
		return &order.PlaceOrderResponse{Order: ord}, nil
	}

	cartResp, err := o.grpcClient.CartService().GetCart(ctx, &cart.GetCartRequest{
		UserId: req.GetUserId(),
	})
	if err != nil {
		o.logger.Error("PlaceOrder: get cart failed", logger.String("user_id", req.GetUserId()), logger.Error(err))
		span.SetTag("error", true)
		span.LogKV("event", "error", "message", err.Error())
		return nil, fmt.Errorf("PlaceOrder: %w", err)
	}
	if cartResp == nil || len(cartResp.GetItems()) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "cart is empty")
	}

	availItems := make([]*inventory.AvailabilityItem, 0, len(cartResp.GetItems()))
	for _, it := range cartResp.GetItems() {
		availItems = append(availItems, &inventory.AvailabilityItem{
			ProductId:         it.GetProductId(),
			RequestedQuantity: it.GetQuantity(),
		})
	}
	availResp, err := o.grpcClient.InventoryService().CheckAvailabilityBatch(ctx, &inventory.CheckAvailabilityBatchRequest{
		Items: availItems,
	})
	if err != nil {
		o.logger.Error("PlaceOrder: check availability failed", logger.Error(err))
		return nil, fmt.Errorf("PlaceOrder: %w", err)
	}
	if !availResp.GetAllAvailable() {
		return nil, status.Error(codes.FailedPrecondition, "some items are out of stock")
	}

	items := make([]storage.OrderItemInput, 0, len(cartResp.GetItems()))
	for _, it := range cartResp.GetItems() {
		items = append(items, storage.OrderItemInput{
			ProductID:   it.GetProductId(),
			ProductName: it.GetProductName(),
			UnitPrice:   it.GetUnitPrice(),
			Quantity:    it.GetQuantity(),
		})
	}
	created, err := o.storage.OrderI().Create(ctx, req.GetUserId(), req.GetIdempotencyKey(), cartResp.GetTotal(), "", items)
	if err != nil {
		o.logger.Error("PlaceOrder: create order failed", logger.String("user_id", req.GetUserId()), logger.String("idempotency_key", req.GetIdempotencyKey()), logger.Error(err))
		span.SetTag("error", true)
		span.LogKV("event", "error", "message", err.Error())
		return nil, fmt.Errorf("PlaceOrder: %w", err)
	}

	go func(orderID, userID string) {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		defer func() {
			if r := recover(); r != nil {
				o.logger.Error("PlaceOrder: goroutine panic", logger.Any("panic", r), logger.String("order_id", orderID), logger.String("user_id", userID))
			}
		}()
		if err := o.storage.CacheI().Create(bgCtx, key, orderID, idempotencyCacheTTL); err != nil {
			o.logger.Error("PlaceOrder: cache create failed (order already created)", logger.String("user_id", userID), logger.String("order_id", orderID), logger.Error(err))
			return
		}
		if _, err := o.grpcClient.CartService().ClearCart(bgCtx, &cart.ClearCartRequest{UserId: userID}); err != nil {
			o.logger.Error("PlaceOrder: clear cart failed (order already created)", logger.String("user_id", userID), logger.String("order_id", orderID), logger.Error(err))
		}
	}(created.GetId(), req.GetUserId())
	return &order.PlaceOrderResponse{Order: created}, nil
}

func (o *OrderService) CancelOrder(ctx context.Context, req *order.CancelOrderRequest) (*order.Order, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.GetOrderId() == "" {
		return nil, status.Error(codes.InvalidArgument, "order_id is required")
	}
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	span, ctx := opentracing.StartSpanFromContext(ctx, "CancelOrder")
	defer span.Finish()
	span.SetTag("order_id", req.GetOrderId())
	span.SetTag("user_id", req.GetUserId())

	ord, err := o.storage.OrderI().GetById(ctx, req.GetOrderId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "order not found")
		}
		o.logger.Error("CancelOrder: get by id failed", logger.String("order_id", req.GetOrderId()), logger.Error(err))
		span.SetTag("error", true)
		return nil, fmt.Errorf("CancelOrder: %w", err)
	}
	if ord.GetUserId() != req.GetUserId() {
		return nil, status.Error(codes.PermissionDenied, "order does not belong to user")
	}
	switch ord.GetStatus() {
	case order.OrderStatus_ORDER_STATUS_PENDING, order.OrderStatus_ORDER_STATUS_CONFIRMED:
	default:
		return nil, status.Error(codes.FailedPrecondition, "only PENDING or CONFIRMED orders can be cancelled")
	}

	if err := o.storage.OrderI().CancelOrder(ctx, req); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "order not found")
		}
		o.logger.Error("CancelOrder: cancel failed", logger.String("order_id", req.GetOrderId()), logger.Error(err))
		span.SetTag("error", true)
		return nil, fmt.Errorf("CancelOrder: %w", err)
	}

	updated, err := o.storage.OrderI().GetById(ctx, req.GetOrderId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "order not found")
		}
		o.logger.Error("CancelOrder: get after cancel failed", logger.String("order_id", req.GetOrderId()), logger.Error(err))
		return nil, fmt.Errorf("CancelOrder: %w", err)
	}
	return updated, nil
}

func (o *OrderService) GetOrder(ctx context.Context, req *order.GetOrderRequest) (*order.Order, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.GetOrderId() == "" {
		return nil, status.Error(codes.InvalidArgument, "order_id is required")
	}
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	span, ctx := opentracing.StartSpanFromContext(ctx, "GetOrder")
	defer span.Finish()
	span.SetTag("order_id", req.GetOrderId())
	span.SetTag("user_id", req.GetUserId())

	ord, err := o.storage.OrderI().GetById(ctx, req.GetOrderId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "order not found")
		}
		o.logger.Error("GetOrder: get by id failed", logger.String("order_id", req.GetOrderId()), logger.Error(err))
		span.SetTag("error", true)
		return nil, fmt.Errorf("GetOrder: %w", err)
	}
	if ord.GetUserId() != req.GetUserId() {
		return nil, status.Error(codes.PermissionDenied, "order does not belong to user")
	}
	return ord, nil
}

func (o *OrderService) ListOrders(ctx context.Context, req *order.ListOrdersRequest) (*order.ListOrdersResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	span, ctx := opentracing.StartSpanFromContext(ctx, "ListOrders")
	defer span.Finish()
	span.SetTag("user_id", req.GetUserId())

	page := req.GetPage()
	if page < 1 {
		page = 1
	}
	pageSize := req.GetPageSize()
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	listReq := &order.ListOrdersRequest{
		UserId:       req.GetUserId(),
		Page:         page,
		PageSize:     pageSize,
		StatusFilter: req.StatusFilter,
		SortOrder:    req.SortOrder,
	}
	res, err := o.storage.OrderI().List(ctx, listReq)
	if err != nil {
		o.logger.Error("ListOrders: list failed", logger.String("user_id", req.GetUserId()), logger.Error(err))
		span.SetTag("error", true)
		return nil, fmt.Errorf("ListOrders: %w", err)
	}
	return res, nil
}

func (o *OrderService) Ping(ctx context.Context, req *order.PingRequest) (*order.PingResponse, error) {
	return &order.PingResponse{Message: "Pong"}, nil
}
