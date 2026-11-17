package main

import (
	"context"
	"flagdown/services/driver-service/internal/grpc"
	"flagdown/services/driver-service/internal/index"
	"flagdown/services/driver-service/internal/service"
	"flagdown/shared/env"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	grpcserver "google.golang.org/grpc"
)

var grpcAddr = env.GetString("GRPC_ADDR", ":9092")

func main() {
	svc := service.New(index.NewMemory())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		cancel()
	}()

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", grpcAddr, err)
	}

	server := grpcserver.NewServer()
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
	server.GracefulStop()
}
