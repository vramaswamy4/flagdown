package main

import (
	"context"
	"errors"
	"flagdown/services/driver-service/internal/events"
	"flagdown/services/driver-service/internal/grpc"
	"flagdown/services/driver-service/internal/index"
	"flagdown/services/driver-service/internal/service"
	"flagdown/shared/env"
	"flagdown/shared/messaging"
	"log"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	grpcserver "google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

var (
	grpcAddr    = env.GetString("GRPC_ADDR", ":9092")
	rabbitmqURI = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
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

	svc := service.New(index.NewMemory())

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

	server := grpcserver.NewServer()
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
