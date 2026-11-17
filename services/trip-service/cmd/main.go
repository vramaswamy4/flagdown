package main

import (
	"context"
	"flagdown/services/trip-service/internal/grpc"
	"flagdown/services/trip-service/internal/infrastructure/events"
	"flagdown/services/trip-service/internal/infrastructure/repository"
	"flagdown/services/trip-service/internal/service"
	"flagdown/shared/env"
	"flagdown/shared/messaging"
	"log"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	grpcserver "google.golang.org/grpc"
)

var (
	grpcAddr    = env.GetString("GRPC_ADDR", ":9093")
	rabbitmqURI = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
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

	// The client library doesn't reconnect. Losing the broker stops the service
	// with a non-zero exit, Kubernetes restarts it, and Connect retries.
	var brokerLost atomic.Bool
	go func() {
		if err := <-broker.Closed(); err != nil {
			log.Printf("RabbitMQ connection lost: %v", err)
			brokerLost.Store(true)
			cancel()
		}
	}()

	svc := service.NewService(repository.NewInmemRepository(), events.NewPublisher(broker))

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", grpcAddr, err)
	}

	server := grpcserver.NewServer()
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
	server.GracefulStop()
	if brokerLost.Load() {
		os.Exit(1)
	}
}
