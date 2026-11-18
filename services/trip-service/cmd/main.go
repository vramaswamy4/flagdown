package main

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"flagdown/services/trip-service/internal/grpc"
	"flagdown/services/trip-service/internal/infrastructure/events"
	"flagdown/services/trip-service/internal/infrastructure/repository"
	"flagdown/services/trip-service/internal/service"
	"flagdown/shared/env"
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

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	grpcserver "google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

var (
	// Prometheus scrapes this; the gRPC port speaks only gRPC.
	metricsAddr = env.GetString("METRICS_ADDR", ":9100")
	grpcAddr    = env.GetString("GRPC_ADDR", ":9093")
	rabbitmqURI = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
	// With no MONGODB_URI the service keeps trips in memory, which is fine for
	// tests and lost on every restart.
	mongoURI      = env.GetString("MONGODB_URI", "")
	mongoDatabase = env.GetString("MONGODB_DATABASE", "flagdown")
	// How long a driver has to answer an offer before it goes to the next one.
	offerTimeout = time.Duration(env.GetInt("OFFER_TIMEOUT_SECONDS", 15)) * time.Second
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

	shutdownTracing, err := tracing.Init(ctx, "trip-service")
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

	// The client library doesn't reconnect. Losing the broker stops the service
	// with a non-zero exit, Kubernetes restarts it, and Connect retries.
	var failed atomic.Bool
	go func() {
		if err := <-broker.Closed(); err != nil {
			log.Printf("RabbitMQ connection lost: %v", err)
			failed.Store(true)
			cancel()
		}
	}()

	repo, closeRepo, err := openRepository(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer closeRepo()

	svc := service.NewService(repo, events.NewPublisher(broker))

	go func() {
		err := events.NewConsumer(broker, svc).Run(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("trip consumer stopped: %v", err)
			failed.Store(true)
			cancel()
		}
	}()

	// Offers nobody answers expire; checking every couple of seconds keeps the
	// wait close to offerTimeout.
	go func() {
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				svc.ExpireOffers(ctx, offerTimeout)
			}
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
	grpc.NewGRPCHandler(server, svc)
	log.Printf("Trip service listening on %s", lis.Addr())

	go func() {
		if err := server.Serve(lis); err != nil {
			log.Printf("gRPC server stopped: %v", err)
			cancel()
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down the trip service")
	// Report not-serving first, so the readiness probe fails and Kubernetes
	// stops sending new calls while the in-flight ones finish.
	healthServer.Shutdown()
	server.GracefulStop()
	if failed.Load() {
		os.Exit(1)
	}
}

// openRepository connects to MongoDB if it's configured, waiting for it with
// backoff like the broker connection, and falls back to memory otherwise.
func openRepository(ctx context.Context) (domain.TripRepository, func(), error) {
	if mongoURI == "" {
		log.Println("MONGODB_URI not set: keeping trips in memory")
		return repository.NewInmemRepository(), func() {}, nil
	}

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(mongoURI))
	if err != nil {
		return nil, nil, fmt.Errorf("configure MongoDB client: %w", err)
	}
	// Connect doesn't touch the network; a ping does.
	err = retry.WithBackoff(ctx, retry.Config{MaxRetries: 20, InitialWait: time.Second, MaxWait: 10 * time.Second}, func() error {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return client.Ping(pingCtx, nil)
	})
	if err != nil {
		return nil, nil, fmt.Errorf("reach MongoDB: %w", err)
	}

	repo, err := repository.NewMongoRepository(ctx, client.Database(mongoDatabase))
	if err != nil {
		return nil, nil, err
	}
	log.Printf("Connected to MongoDB, database %s", mongoDatabase)
	return repo, func() { _ = client.Disconnect(context.Background()) }, nil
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
