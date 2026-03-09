package grpcclient

import (
    "fmt"
    "time"

    otgrpc "github.com/opentracing-contrib/go-grpc"
    "github.com/opentracing/opentracing-go"
    "gitlab.com/swiftorder/order_service/config"
    "gitlab.com/swiftorder/order_service/swiftorder/cart"
    "gitlab.com/swiftorder/order_service/swiftorder/inventory"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"
    "google.golang.org/grpc/keepalive"
)

type GrpcClientI interface {
    CartService() cart.CartServiceClient
    InventoryService() inventory.InventoryServiceClient
    Close() error
}

type grpcClients struct {
    cartConn      *grpc.ClientConn
    inventoryConn *grpc.ClientConn
}

func New(cfg config.Config) (GrpcClientI, error) {
    cartConn, err := newConn(fmt.Sprintf("%s:%s", cfg.CartServiceHost, cfg.CartServicePort))
    if err != nil {
        return nil, fmt.Errorf("grpcclient: cart: %w", err)
    }

    inventoryConn, err := newConn(fmt.Sprintf("%s:%s", cfg.InventoryServiceHost, cfg.InventoryServicePort))
    if err != nil {
        cartConn.Close()
        return nil, fmt.Errorf("grpcclient: inventory: %w", err)
    }

    return &grpcClients{
        cartConn:      cartConn,
        inventoryConn: inventoryConn,
    }, nil
}

func newConn(addr string) (*grpc.ClientConn, error) {
    return grpc.NewClient(
        addr,
        grpc.WithTransportCredentials(insecure.NewCredentials()),

        grpc.WithKeepaliveParams(keepalive.ClientParameters{
            Time:                10 * time.Second,
            Timeout:             10 * time.Second,
            PermitWithoutStream: true,
        }),

        grpc.WithDefaultServiceConfig(`{
            "loadBalancingPolicy": "round_robin",
            "methodConfig": [{
                "name": [{}],
                "retryPolicy": {
                    "maxAttempts": 3,
                    "initialBackoff": "0.5s",
                    "maxBackoff": "5s",
                    "backoffMultiplier": 2,
                    "retryableStatusCodes": ["UNAVAILABLE", "RESOURCE_EXHAUSTED"]
                },
                "timeout": "10s"
            }]
        }`),

        grpc.WithUnaryInterceptor(
            otgrpc.OpenTracingClientInterceptor(opentracing.GlobalTracer()),
        ),
        grpc.WithStreamInterceptor(
            otgrpc.OpenTracingStreamClientInterceptor(opentracing.GlobalTracer()),
        ),
    )
}

func (g *grpcClients) CartService() cart.CartServiceClient {
    return cart.NewCartServiceClient(g.cartConn)
}

func (g *grpcClients) InventoryService() inventory.InventoryServiceClient {
    return inventory.NewInventoryServiceClient(g.inventoryConn)
}

func (g *grpcClients) Close() error {
    if err := g.cartConn.Close(); err != nil {
        return fmt.Errorf("grpcclient: cart close: %w", err)
    }
    if err := g.inventoryConn.Close(); err != nil {
        return fmt.Errorf("grpcclient: inventory close: %w", err)
    }
    return nil
}