package main

import (
	"context"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/opentracing/opentracing-go"
	jaeger "github.com/uber/jaeger-client-go"
	jaeger_config "github.com/uber/jaeger-client-go/config"

	"gitlab.com/swiftorder/order_service/config"
	"gitlab.com/swiftorder/order_service/grpc"
	grpcclient "gitlab.com/swiftorder/order_service/grpc/grpc_client"
	"gitlab.com/swiftorder/order_service/pkg/kafka"
	"gitlab.com/swiftorder/order_service/pkg/logger"
	"gitlab.com/swiftorder/order_service/pkg/worker"
	"gitlab.com/swiftorder/order_service/storage/postgres"
)

func main() {
	cfg := config.Load()

	log := logger.New(cfg.LogLevel, "order_service")
	defer logger.Cleanup(log)

	// Jaeger
	jaegerCfg := &jaeger_config.Configuration{
		ServiceName: cfg.ServiceName + "-" + cfg.Environment,
		Sampler:     &jaeger_config.SamplerConfig{Type: "const", Param: 1},
		Reporter: &jaeger_config.ReporterConfig{
			LogSpans:           false,
			LocalAgentHostPort: cfg.JaegerURL,
		},
	}
	tracer, closer, err := jaegerCfg.NewTracer(jaeger_config.Logger(jaeger.StdLogger))
	if err != nil {
		log.Error("jaeger error", logger.Error(err))
	} else {
		log.Info("jaeger is running", logger.String("host", cfg.JaegerURL))
		defer closer.Close()
		opentracing.SetGlobalTracer(tracer)
	}

	// Postgres
	pgStore, err := postgres.NewPostgres(context.Background(), cfg, log)
	if err != nil {
		log.Fatal("postgres.NewPostgres", logger.Error(err))
	}

	brokers := []string{cfg.KafkaHost + ":" + cfg.KafkaPort}
	if err := kafka.CreateTopicsIfNotExist(brokers, []string{
		kafka.TopicOrdersEvents,
		kafka.TopicInventoryEvents,
		kafka.TopicPaymentsEvents,
	}); err != nil {
		log.Error("kafka: create topics failed", logger.Error(err))
	} else {
		log.Info("kafka: topics ready")
	}
	// Kafka
	kafkaProducer, err := kafka.NewProducer([]string{cfg.KafkaHost + ":" + cfg.KafkaPort}, log)
	if err != nil {
		log.Error("kafka.NewProducer failed, outbox worker disabled", logger.Error(err))
		kafkaProducer = nil
	}

	// Outbox Worker run
	workerCtx, workerCancel := context.WithCancel(context.Background())
	outboxWorker := worker.NewOutboxWorker(pgStore, kafkaProducer, log)
	var wg sync.WaitGroup
	if kafkaProducer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outboxWorker.Run(workerCtx)
		}()
	}

	eventConsumer := worker.NewEventConsumer(pgStore, log)
	consumerCfg := kafka.DefaultConsumerConfig(
		[]string{cfg.KafkaHost + ":" + cfg.KafkaPort},
		"order-service",
		[]string{kafka.TopicInventoryEvents, kafka.TopicPaymentsEvents},
	)
	kafkaConsumer, err := kafka.NewConsumer(consumerCfg, eventConsumer.Handle, log)
	if err != nil {
		log.Error("kafka.NewConsumer failed, event consuming disabled", logger.Error(err))
		kafkaConsumer = nil
	}
	if kafkaConsumer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := kafkaConsumer.Start(workerCtx); err != nil {
				log.Error("kafka consumer stopped", logger.Error(err))
			}
		}()
	}
	// gRPC clients
	scvs, err := grpcclient.New(cfg)
	if err != nil {
		log.Fatal("grpcclient.New", logger.Error(err))
	}

	// gRPC server
	grpcServer := grpc.SetUpServer(cfg, log, pgStore, scvs, kafkaProducer)
	lis, err := net.Listen("tcp", cfg.RPCPort)
	if err != nil {
		log.Fatal("RPC listen error", logger.Error(err))
	}

	// gRPC in goroutine run — main thread signal wait
	go func() {
		log.Info("gRPC server listening", logger.String("port", cfg.RPCPort))
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatal("gRPC Serve", logger.Error(err))
		}
	}()

	// Signal wait — SIGINT (Ctrl+C), SIGTERM (docker stop, k8s)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit

	log.Info("shutdown signal received", logger.String("signal", sig.String()))

	// ── Graceful shutdown — important order ──

	// 1. gRPC — new requests accept, existing stop
	log.Info("stopping gRPC server...")
	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		log.Info("gRPC server stopped")
	case <-time.After(30 * time.Second):
		log.Error("gRPC graceful stop timeout, forcing stop")
		grpcServer.Stop()
	}

	log.Info("closing grpc clients...")
	if err := scvs.Close(); err != nil {
		log.Error("grpc clients close failed", logger.Error(err))
	}

	// 2. Outbox Worker — current batch stop
	log.Info("stopping outbox worker...")
	workerCancel()
	wg.Wait()
	log.Info("outbox worker stopped")

	if kafkaConsumer != nil {
		log.Info("closing kafka consumer...")
		if err := kafkaConsumer.Close(); err != nil {
			log.Error("kafka consumer close failed", logger.Error(err))
		}
	}

	// 3. Kafka — all messages sent
	if kafkaProducer != nil {
		log.Info("closing kafka producer...")
		if err := kafkaProducer.Close(); err != nil {
			log.Error("kafka producer close failed", logger.Error(err))
		}
	}

	// 4. Postgres — conn close
	log.Info("closing postgres...")
	pgStore.CloseDB()

	log.Info("shutdown complete")
}
