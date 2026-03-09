package grpc

import (
	otgrpc "github.com/opentracing-contrib/go-grpc"
	"github.com/opentracing/opentracing-go"
	"gitlab.com/swiftorder/order_service/config"
	grpcclient "gitlab.com/swiftorder/order_service/grpc/grpc_client"
	"gitlab.com/swiftorder/order_service/grpc/service"
	"gitlab.com/swiftorder/order_service/pkg/kafka"
	"gitlab.com/swiftorder/order_service/pkg/logger"
	"gitlab.com/swiftorder/order_service/storage"
	"gitlab.com/swiftorder/order_service/swiftorder/order"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func SetUpServer(cfg config.Config, log logger.Logger, storage storage.StorageI, grpcClient grpcclient.GrpcClientI, kafkaProducer kafka.Producer) (grpcServer *grpc.Server) {
	grpcServer = grpc.NewServer(
		grpc.UnaryInterceptor(
			otgrpc.OpenTracingServerInterceptor(opentracing.GlobalTracer())),
		grpc.StreamInterceptor(
			otgrpc.OpenTracingStreamServerInterceptor(opentracing.GlobalTracer())),
		grpc.MaxRecvMsgSize(10*1024*1024),
	)

	orderService := service.NewOrderService(cfg, storage, log, grpcClient, kafkaProducer)
	order.RegisterOrderServiceServer(grpcServer, orderService)

	reflection.Register(grpcServer)
	return
}
