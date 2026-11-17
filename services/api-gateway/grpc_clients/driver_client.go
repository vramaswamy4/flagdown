package grpc_clients

import (
	"flagdown/shared/env"
	pb "flagdown/shared/proto/driver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type driverServiceClient struct {
	Client pb.DriverServiceClient
	conn   *grpc.ClientConn
}

func NewDriverServiceClient() (*driverServiceClient, error) {
	conn, err := grpc.NewClient(
		env.GetString("DRIVER_SERVICE_URL", "driver-service:9092"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}
	return &driverServiceClient{Client: pb.NewDriverServiceClient(conn), conn: conn}, nil
}

func (c *driverServiceClient) Close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}
