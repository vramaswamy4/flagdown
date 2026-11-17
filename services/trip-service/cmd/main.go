package main

import (
	"context"
	"errors"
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
	"time"

	grpcserver "google.golang.org/grpc"
)

var (
	grpcAddr    = env.GetString("GRPC_ADDR", ":9093")
	rabbitmqURI = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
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

	svc := service.NewService(repository.NewInmemRepository(), events.NewPublisher(broker))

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
	if failed.Load() {
		os.Exit(1)
	}
}
