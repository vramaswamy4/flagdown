package main

import (
	"context"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/services/driver-service/internal/events"
	"flagdown/services/driver-service/internal/grpc"
	"flagdown/services/driver-service/internal/index"
	"flagdown/services/driver-service/internal/service"
	"flagdown/shared/env"
	"flagdown/shared/geo"
	"flagdown/shared/messaging"
	"flagdown/shared/metrics"
	"flagdown/shared/retry"
	"flagdown/shared/tracing"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	grpcserver "google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

var (
	// Prometheus scrapes this; the gRPC port speaks only gRPC.
	metricsAddr = env.GetString("METRICS_ADDR", ":9100")
	grpcAddr    = env.GetString("GRPC_ADDR", ":9092")
	rabbitmqURI = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
	// Without REDIS_ADDR the index is in memory: fine for one replica, but
	// nothing feeds it positions, so it only suits tests.
	redisAddr = env.GetString("REDIS_ADDR", "")
	// How far from the pickup a driver can be and still be offered the trip.
	matchRadiusMeters = float64(env.GetInt("MATCH_RADIUS_METERS", 10000))
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		cancel()
	}()

	shutdownTracing, err := tracing.Init(ctx, "driver-service")
	if err != nil {
		log.Fatal(err)
	}
	defer flushTraces(shutdownTracing)

	broker, err := messaging.Connect(ctx, rabbitmqURI)
	if err != nil {
		log.Fatal(err)
	}
	defer broker.Close()
	log.Println("Connected to RabbitMQ")

	// Either losing the broker or the consumer stopping on its own ends the
	// process with a non-zero exit, so Kubernetes restarts it and it reconnects.
	var failed atomic.Bool
	go func() {
		if err := <-broker.Closed(); err != nil {
			log.Printf("RabbitMQ connection lost: %v", err)
			failed.Store(true)
			cancel()
		}
	}()

	idx, err := openIndex(ctx)
	if err != nil {
		log.Fatal(err)
	}
	svc := service.New(idx)

	go func() {
		err := events.NewTripConsumer(broker, svc, matchRadiusMeters).Run(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("trip consumer stopped: %v", err)
			failed.Store(true)
			cancel()
		}
	}()

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", grpcAddr, err)
	}

	metrics.Serve(metricsAddr)
	server := grpcserver.NewServer(grpcserver.UnaryInterceptor(metrics.UnaryServerInterceptor()), tracing.GRPCServer())
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(server, healthServer)
	grpc.Register(server, svc)
	log.Printf("Driver service listening on %s", lis.Addr())

	go func() {
		if err := server.Serve(lis); err != nil {
			log.Printf("gRPC server stopped: %v", err)
			cancel()
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down the driver service")
	// Report not-serving first, so the readiness probe fails and Kubernetes
	// stops sending new calls while the in-flight ones finish.
	healthServer.Shutdown()
	server.GracefulStop()
	if failed.Load() {
		os.Exit(1)
	}
}

func openIndex(ctx context.Context) (domain.DriverIndex, error) {
	if redisAddr == "" {
		log.Println("REDIS_ADDR not set: using an in-memory index that receives no positions")
		return index.NewMemory(), nil
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	err := retry.WithBackoff(ctx, retry.Config{MaxRetries: 20, InitialWait: time.Second, MaxWait: 10 * time.Second}, func() error {
		return rdb.Ping(ctx).Err()
	})
	if err != nil {
		return nil, fmt.Errorf("reach Redis at %s: %w", redisAddr, err)
	}
	log.Println("Connected to Redis")
	return index.NewRedis(geo.NewStore(rdb)), nil
}

// flushTraces sends the spans still buffered, giving up after a few seconds
// so a missing collector can't hold up shutdown.
func flushTraces(shutdown func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		log.Printf("flush traces: %v", err)
	}
}
