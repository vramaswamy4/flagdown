package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"flagdown/services/api-gateway/grpc_clients"
	"flagdown/shared/contracts"
	"flagdown/shared/env"
	"flagdown/shared/messaging"
	"flagdown/shared/stream"
	"flagdown/shared/tracing"

	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	httpAddr     = env.GetString("HTTP_ADDR", ":8081")
	rabbitmqURI  = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
	kafkaBrokers = env.GetString("KAFKA_BROKERS", "localhost:29092")
	// Signs Stripe's webhook deliveries; from the gitignored secrets.yaml.
	stripeWebhookSecret = env.GetString("STRIPE_WEBHOOK_SECRET", "")
)

func main() {
	log.Println("Starting API Gateway")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	shutdownTracing, err := tracing.Init(ctx, "api-gateway")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTracing(flushCtx)
	}()

	// grpc.NewClient doesn't dial; it connects on the first call and reconnects
	// on its own, so the gateway can start before the services it calls.
	tripClient, err := grpc_clients.NewTripServiceClient()
	if err != nil {
		log.Fatalf("trip service client: %v", err)
	}
	defer tripClient.Close()

	driverClient, err := grpc_clients.NewDriverServiceClient()
	if err != nil {
		log.Fatalf("driver service client: %v", err)
	}
	defer driverClient.Close()

	broker, err := messaging.Connect(ctx, rabbitmqURI)
	if err != nil {
		log.Fatal(err)
	}
	defer broker.Close()
	log.Println("Connected to RabbitMQ")

	positions, err := stream.Connect(ctx, kafkaBrokers, kgo.DefaultProduceTopic(contracts.DriverLocationsTopic))
	if err != nil {
		log.Fatal(err)
	}
	// Deferred calls run in reverse: flush what's buffered, then close.
	defer positions.Close()
	defer positions.Flush(context.Background())
	if err := stream.EnsureTopic(ctx, positions, contracts.DriverLocationsTopic, 3); err != nil {
		log.Fatal(err)
	}
	log.Println("Connected to Kafka")

	// Positions back out of the stream, for riders' maps. A separate client:
	// the producer's flush on shutdown shouldn't wait on a fetch.
	following, err := stream.Connect(ctx, kafkaBrokers,
		kgo.ConsumeTopics(contracts.DriverLocationsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	if err != nil {
		log.Fatal(err)
	}
	defer following.Close()
	near := newNearby()
	go near.follow(ctx, following)
	go near.push(ctx, nearbyEvery)

	conns := newConnections()
	trips := newRecentTrips()

	// Losing the broker, or the subscription stopping, ends the process with a
	// non-zero exit so Kubernetes restarts it and it reconnects. That drops
	// every open socket, which in-process reconnection would avoid.
	brokerFailed := make(chan error, 2)
	go func() {
		if err := <-broker.Closed(); err != nil {
			brokerFailed <- err
		}
	}()
	go func() {
		err := broker.Subscribe(ctx, notificationKeys, both(notify(conns), trips.record))
		if err != nil && !errors.Is(err, context.Canceled) {
			brokerFailed <- err
		}
	}()

	server := &http.Server{
		Addr: httpAddr,
		Handler: routes(
			&tripHandlers{trip: tripClient.Client},
			&wsHandlers{driverService: driverClient.Client, conns: conns, broker: broker, positions: &kafkaPositions{cl: positions}, nearby: near},
			&opsHandlers{trips: trips, nearby: near, replayer: &kafkaReplayer{brokers: kafkaBrokers, admin: positions, topic: contracts.DriverLocationsTopic}},
			&webhookHandlers{secret: stripeWebhookSecret, broker: broker},
		),
	}

	serverErrors := make(chan error, 1)
	go func() {
		log.Printf("Server listening on %s", httpAddr)
		serverErrors <- server.ListenAndServe()
	}()

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	exitCode := 0
	select {
	case err := <-serverErrors:
		log.Printf("HTTP server stopped: %v", err)
		exitCode = 1
	case err := <-brokerFailed:
		log.Printf("RabbitMQ: %v", err)
		exitCode = 1
	case sig := <-shutdown:
		log.Printf("Shutting down on %v", sig)
	}

	shutdownCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("could not stop the server gracefully: %v", err)
		server.Close()
	}
	cancel()
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}
