package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"flagdown/services/api-gateway/grpc_clients"
	"flagdown/shared/env"
)

var (
	httpAddr = env.GetString("HTTP_ADDR", ":8081")
)

func main() {
	log.Println("Starting API Gateway")

	// grpc.NewClient doesn't dial; it connects on the first call and reconnects
	// on its own, so the gateway can start before the trip service is up.
	tripClient, err := grpc_clients.NewTripServiceClient()
	if err != nil {
		log.Fatalf("trip service client: %v", err)
	}
	defer tripClient.Close()
	trips := &tripHandlers{trip: tripClient.Client}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /trip/preview", enableCORS(trips.previewTrip))
	mux.HandleFunc("POST /trip/start", enableCORS(trips.startTrip))
	mux.HandleFunc("/ws/drivers", handleDriversWebSocket)
	mux.HandleFunc("/ws/riders", handleRidersWebSocket)

	server := &http.Server{
		Addr:    httpAddr,
		Handler: mux,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Server listening on %s", httpAddr)
		serverErrors <- server.ListenAndServe()
	}()

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-serverErrors:
		log.Printf("Error starting the server: %v", err)

	case sig := <-shutdown:
		log.Printf("server is shutting down due to %v signal:", sig)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(ctx); err != nil {
			log.Printf("could not stop the server gracefully: %v", err)
			server.Close()
		}
	}
}
