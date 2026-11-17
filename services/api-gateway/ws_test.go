package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	pb "flagdown/shared/proto/driver"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeDriverService records calls on channels so tests can wait for them.
type fakeDriverService struct {
	registerErr  error
	registered   chan *pb.RegisterDriverRequest
	located      chan *pb.UpdateDriverLocationRequest
	unregistered chan string
}

func newFakeDriverService() *fakeDriverService {
	return &fakeDriverService{
		registered:   make(chan *pb.RegisterDriverRequest, 10),
		located:      make(chan *pb.UpdateDriverLocationRequest, 10),
		unregistered: make(chan string, 10),
	}
}

func (f *fakeDriverService) RegisterDriver(ctx context.Context, in *pb.RegisterDriverRequest, _ ...grpc.CallOption) (*pb.RegisterDriverResponse, error) {
	f.registered <- in
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	return &pb.RegisterDriverResponse{Driver: &pb.Driver{
		Id: in.GetDriverID(), Name: "Ana Torres", CarPlate: "7ABC123", PackageSlug: in.GetPackageSlug(),
	}}, nil
}

func (f *fakeDriverService) UnregisterDriver(ctx context.Context, in *pb.UnregisterDriverRequest, _ ...grpc.CallOption) (*pb.UnregisterDriverResponse, error) {
	f.unregistered <- in.GetDriverID()
	return &pb.UnregisterDriverResponse{}, nil
}

func (f *fakeDriverService) UpdateDriverLocation(ctx context.Context, in *pb.UpdateDriverLocationRequest, _ ...grpc.CallOption) (*pb.UpdateDriverLocationResponse, error) {
	f.located <- in
	return &pb.UpdateDriverLocationResponse{}, nil
}

func gatewayWith(t *testing.T, drivers *fakeDriverService) string {
	t.Helper()
	srv := httptest.NewServer(routes(&tripHandlers{trip: &fakeTripClient{t: t}}, &wsHandlers{driverService: drivers}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func TestDriverSocketLifecycle(t *testing.T) {
	drivers := newFakeDriverService()
	url := gatewayWith(t, drivers) + "/ws/drivers?userID=d1&packageSlug=sedan"

	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}

	reg := receive(t, drivers.registered, "RegisterDriver")
	if reg.GetDriverID() != "d1" || reg.GetPackageSlug() != "sedan" {
		t.Errorf("registered %v", reg)
	}

	// The first message is the registration, in the shape the web app reads.
	var msg struct {
		Type string `json:"type"`
		Data struct {
			ID       string `json:"id"`
			Name     string `json:"name"`
			CarPlate string `json:"carPlate"`
		} `json:"data"`
	}
	if err := conn.ReadJSON(&msg); err != nil {
		t.Fatal(err)
	}
	if msg.Type != contracts.DriverCmdRegister || msg.Data.ID != "d1" || msg.Data.Name != "Ana Torres" || msg.Data.CarPlate != "7ABC123" {
		t.Errorf("first message = %+v", msg)
	}

	// The location report the web app sends right after connecting.
	if err := conn.WriteMessage(websocket.TextMessage, []byte(
		`{"type":"driver.cmd.location","data":{"location":{"latitude":37.7749,"longitude":-122.4194},"geohash":"9q8yyk8"}}`,
	)); err != nil {
		t.Fatal(err)
	}
	loc := receive(t, drivers.located, "UpdateDriverLocation")
	if loc.GetDriverID() != "d1" || loc.GetLocation().GetLatitude() != 37.7749 || loc.GetLocation().GetLongitude() != -122.4194 {
		t.Errorf("forwarded %v", loc)
	}

	// Closing the tab takes the driver offline.
	_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, ""))
	conn.Close()
	if id := receive(t, drivers.unregistered, "UnregisterDriver"); id != "d1" {
		t.Errorf("unregistered %q, want d1", id)
	}
}

func TestMalformedLocationIsIgnored(t *testing.T) {
	drivers := newFakeDriverService()
	conn, _, err := websocket.DefaultDialer.Dial(gatewayWith(t, drivers)+"/ws/drivers?userID=d1&packageSlug=sedan", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var first json.RawMessage
	_ = conn.ReadJSON(&first)

	_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"driver.cmd.location","data":{"geohash":"9q8yyk8"}}`))
	_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"driver.cmd.location","data":{"location":{"latitude":1,"longitude":2}}}`))

	// Only the well-formed one gets through, and the socket survived the bad one.
	if loc := receive(t, drivers.located, "UpdateDriverLocation"); loc.GetLocation().GetLatitude() != 1 {
		t.Errorf("forwarded %v, want the second message", loc)
	}
}

// Bad requests get a readable HTTP error instead of a socket that opens and
// immediately closes.
func TestSocketsRejectBadRequestsBeforeUpgrading(t *testing.T) {
	unavailable := newFakeDriverService()
	unavailable.registerErr = status.Error(codes.Unavailable, "connection refused")
	rejecting := newFakeDriverService()
	rejecting.registerErr = status.Error(codes.InvalidArgument, "unknown ride package")

	tests := []struct {
		name       string
		drivers    *fakeDriverService
		path       string
		wantStatus int
	}{
		{"driver without package", newFakeDriverService(), "/ws/drivers?userID=d1", http.StatusBadRequest},
		{"driver without ID", newFakeDriverService(), "/ws/drivers?packageSlug=sedan", http.StatusBadRequest},
		{"rider without ID", newFakeDriverService(), "/ws/riders", http.StatusBadRequest},
		{"unknown package", rejecting, "/ws/drivers?userID=d1&packageSlug=boat", http.StatusBadRequest},
		{"driver service down", unavailable, "/ws/drivers?userID=d1&packageSlug=sedan", http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, resp, err := websocket.DefaultDialer.Dial(gatewayWith(t, tt.drivers)+tt.path, nil)
			if err == nil {
				t.Fatal("socket opened; want the upgrade refused")
			}
			if resp == nil || resp.StatusCode != tt.wantStatus {
				t.Fatalf("got %v, want HTTP %d", resp, tt.wantStatus)
			}
			select {
			case id := <-tt.drivers.unregistered:
				t.Errorf("unregistered %q for a driver that never registered", id)
			default:
			}
		})
	}
}
