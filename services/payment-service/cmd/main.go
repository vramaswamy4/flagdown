// Command payment-service opens a Stripe Checkout session for every trip that
// gets a driver, and sends the rider the link to pay.
package main

import (
	"context"
	"errors"
	"flagdown/services/payment-service/internal/checkout"
	"flagdown/shared/env"
	"flagdown/shared/messaging"
	"flagdown/shared/metrics"
	"flagdown/shared/tracing"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

var (
	rabbitmqURI = env.GetString("RABBITMQ_URI", "amqp://flagdown:flagdown@localhost:5672/")
	httpAddr    = env.GetString("HTTP_ADDR", ":9100")
	// Where Checkout sends the rider back to.
	webURL = env.GetString("WEB_URL", "http://localhost:3000")
	// From the gitignored secrets.yaml; must be a test-mode key.
	stripeKey = env.GetString("STRIPE_SECRET_KEY", "")
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if stripeKey == "" {
		log.Fatal("STRIPE_SECRET_KEY is not set: add Stripe test keys to infra/development/k8s/secrets.yaml (see the README)")
	}

	shutdownTracing, err := tracing.Init(ctx, "payment-service")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTracing(flushCtx)
	}()

	broker, err := messaging.Connect(ctx, rabbitmqURI)
	if err != nil {
		log.Fatal(err)
	}
	defer broker.Close()
	log.Println("Connected to RabbitMQ")

	// Calls to Stripe show in the trace as client spans under the message that
	// caused them.
	httpClient := &http.Client{Transport: tracing.Transport(nil), Timeout: 30 * time.Second}
	handler := checkout.NewHandler(checkout.NewStripeSessions(stripeKey, webURL, "", httpClient), broker)

	go serveHealth()

	// The client library doesn't reconnect: losing the broker ends the process
	// with a non-zero exit, Kubernetes restarts it, and Connect retries.
	consumeErr := make(chan error, 1)
	go func() { consumeErr <- broker.Consume(ctx, messaging.PaymentSessionsQueue, handler.Handle) }()

	select {
	case err := <-consumeErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("consumer stopped: %v", err)
			os.Exit(1)
		}
	case err := <-broker.Closed():
		log.Printf("RabbitMQ connection lost: %v", err)
		os.Exit(1)
	case <-ctx.Done():
	}
	log.Println("Shutting down the payment service")
}

func serveHealth() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.Handle("GET /metrics", metrics.Handler())
	if err := http.ListenAndServe(httpAddr, mux); err != nil {
		log.Printf("health server: %v", err)
	}
}
