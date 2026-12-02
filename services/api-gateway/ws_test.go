package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	pb "flagdown/shared/proto/driver"
	tripPb "flagdown/shared/proto/trip"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeDriverService records calls on channels so tests can wait for them.
type fakeDriverService struct {
	registerErr  error
	registered   chan *pb.RegisterDriverRequest
	unregistered chan string
}

func newFakeDriverService() *fakeDriverService {
	return &fakeDriverService{
		registered:   make(chan *pb.RegisterDriverRequest, 10),
		unregistered: make(chan string, 10),
	}
}

// fakePositions records the positions the gateway would produce to Kafka.
type fakePositions struct {
	published chan contracts.DriverPosition
}

func (f *fakePositions) PublishPosition(ctx context.Context, p contracts.DriverPosition) {
	f.published <- p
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

// fakeBroker records what the gateway publishes.
type fakeBroker struct {
	published chan published
}

type published struct {
	key   string
	msg   contracts.AmqpMessage
	trace trace.TraceID // the trace the publish was made in
}

func (f *fakeBroker) Publish(ctx context.Context, key string, msg contracts.AmqpMessage) error {
	f.published <- published{key, msg, trace.SpanContextFromContext(ctx).TraceID()}
	return nil
}

func gatewayWith(t *testing.T, drivers *fakeDriverService) string {
	t.Helper()
	url, _, _, _ := gatewayWithBroker(t, drivers)
	return url
}

func gatewayWithBroker(t *testing.T, drivers *fakeDriverService) (string, *fakeBroker, *connections, *fakePositions) {
	t.Helper()
	broker := &fakeBroker{published: make(chan published, 10)}
	positions := &fakePositions{published: make(chan contracts.DriverPosition, 10)}
	conns := newConnections()
	srv := httptest.NewServer(routes(
		&tripHandlers{trip: &fakeTripClient{t: t}},
		&wsHandlers{driverService: drivers, conns: conns, broker: broker, positions: positions, nearby: newNearby()},
		&opsHandlers{trips: newRecentTrips(), nearby: newNearby()},
		&webhookHandlers{},
	))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), broker, conns, positions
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
	base, _, _, positions := gatewayWithBroker(t, drivers)
	url := base + "/ws/drivers?userID=d1&packageSlug=sedan"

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
	// It goes to the location stream, with the package from the registration.
	pos := receive(t, positions.published, "a produced position")
	if pos.DriverID != "d1" || pos.PackageSlug != "sedan" || pos.Latitude != 37.7749 || pos.Longitude != -122.4194 || pos.At.IsZero() {
		t.Errorf("produced %+v", pos)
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
	base, _, _, positions := gatewayWithBroker(t, drivers)
	conn, _, err := websocket.DefaultDialer.Dial(base+"/ws/drivers?userID=d1&packageSlug=sedan", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var first json.RawMessage
	_ = conn.ReadJSON(&first)

	_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"driver.cmd.location","data":{"geohash":"9q8yyk8"}}`))
	_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"driver.cmd.location","data":{"location":{"latitude":-122.4,"longitude":37.7}}}`))
	_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"driver.cmd.location","data":{"location":{"latitude":1,"longitude":2}}}`))

	// Only the well-formed, in-range one gets through, and the socket survived
	// the bad ones.
	if pos := receive(t, positions.published, "a produced position"); pos.Latitude != 1 {
		t.Errorf("produced %+v, want the third message", pos)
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

func dialDriver(t *testing.T, url, id string) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(url+"/ws/drivers?userID="+id+"&packageSlug=sedan", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var registration json.RawMessage
	if err := conn.ReadJSON(&registration); err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestDriverAnswersArePublished(t *testing.T) {
	url, broker, _, _ := gatewayWithBroker(t, newFakeDriverService())
	conn := dialDriver(t, url, "d1")

	// Exactly what the web app's driver screen sends.
	_ = conn.WriteMessage(websocket.TextMessage, []byte(
		`{"type":"driver.cmd.trip_accept","data":{"tripID":"t1","riderID":"rider-1","driver":{"id":"d1","name":"Ana Torres","location":{"latitude":37.7,"longitude":-122.4}}}}`,
	))
	got := receive(t, broker.published, "published accept")
	if got.key != contracts.DriverCmdTripAccept || got.msg.OwnerID != "d1" {
		t.Errorf("published %s owned by %q", got.key, got.msg.OwnerID)
	}
	var data contracts.DriverTripResponseData
	if err := json.Unmarshal(got.msg.Data, &data); err != nil || data.TripID != "t1" || data.Driver.GetId() != "d1" {
		t.Errorf("payload = %s", got.msg.Data)
	}
}

// One driver mustn't be able to answer an offer made to another.
func TestAnswerForAnotherDriverIsIgnored(t *testing.T) {
	url, broker, _, _ := gatewayWithBroker(t, newFakeDriverService())
	conn := dialDriver(t, url, "d1")

	_ = conn.WriteMessage(websocket.TextMessage, []byte(
		`{"type":"driver.cmd.trip_accept","data":{"tripID":"t1","riderID":"rider-1","driver":{"id":"d2"}}}`,
	))
	_ = conn.WriteMessage(websocket.TextMessage, []byte(
		`{"type":"driver.cmd.trip_decline","data":{"tripID":"t1","riderID":"rider-1","driver":{"id":"d1"}}}`,
	))
	// Only the decline, which names d1, gets through.
	if got := receive(t, broker.published, "published decline"); got.key != contracts.DriverCmdTripDecline {
		t.Errorf("published %s, want only the decline", got.key)
	}
}

func TestNotificationsReachTheOwnersSocket(t *testing.T) {
	url, _, conns, _ := gatewayWithBroker(t, newFakeDriverService())

	rider, _, err := websocket.DefaultDialer.Dial(url+"/ws/riders?userID=rider-1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rider.Close()
	driver := dialDriver(t, url, "d1")

	// Wait until both sockets are registered.
	deadline := time.Now().Add(2 * time.Second)
	for {
		conns.mu.RLock()
		n := len(conns.users)
		conns.mu.RUnlock()
		if n == 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	handler := notify(conns)
	ctx := context.Background()

	// The rider reads the trip itself, with data.driver on driver_assigned.
	assigned, _ := json.Marshal(contracts.TripEventData{Trip: &tripPb.Trip{Id: "t1", Driver: &tripPb.TripDriver{Id: "d1", Name: "Ana Torres"}}})
	_ = handler(ctx, messaging.Message{RoutingKey: contracts.TripEventDriverAssigned, AmqpMessage: contracts.AmqpMessage{OwnerID: "rider-1", Data: assigned}})

	var riderMsg struct {
		Type string `json:"type"`
		Data struct {
			Driver struct {
				Name string `json:"name"`
			} `json:"driver"`
		} `json:"data"`
	}
	_ = rider.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err := rider.ReadJSON(&riderMsg); err != nil {
		t.Fatal(err)
	}
	if riderMsg.Type != contracts.TripEventDriverAssigned || riderMsg.Data.Driver.Name != "Ana Torres" {
		t.Errorf("rider got %+v", riderMsg)
	}

	// The rider reads the payment link as published.
	session, _ := json.Marshal(contracts.PaymentSessionData{TripID: "t1", SessionID: "cs_1", URL: "https://checkout.stripe.com/c/pay/cs_1", AmountCents: 1606, Currency: "usd"})
	_ = handler(ctx, messaging.Message{RoutingKey: contracts.PaymentEventSessionCreated, AmqpMessage: contracts.AmqpMessage{OwnerID: "rider-1", Data: session}})

	var payMsg struct {
		Type string                       `json:"type"`
		Data contracts.PaymentSessionData `json:"data"`
	}
	_ = rider.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err := rider.ReadJSON(&payMsg); err != nil {
		t.Fatal(err)
	}
	if payMsg.Type != contracts.PaymentEventSessionCreated || payMsg.Data.URL == "" || payMsg.Data.AmountCents != 1606 {
		t.Errorf("rider got %+v", payMsg)
	}

	// The driver reads data.trip on an offer.
	offer, _ := json.Marshal(contracts.DriverTripRequestData{Trip: &tripPb.Trip{Id: "t1"}, Driver: &tripPb.TripDriver{Id: "d1"}})
	_ = handler(ctx, messaging.Message{RoutingKey: contracts.DriverCmdTripRequest, AmqpMessage: contracts.AmqpMessage{OwnerID: "d1", Data: offer}})

	var driverMsg struct {
		Type string `json:"type"`
		Data struct {
			Trip struct {
				ID string `json:"id"`
			} `json:"trip"`
		} `json:"data"`
	}
	_ = driver.SetReadDeadline(time.Now().Add(2 * time.Second))
	if err := driver.ReadJSON(&driverMsg); err != nil {
		t.Fatal(err)
	}
	if driverMsg.Type != contracts.DriverCmdTripRequest || driverMsg.Data.Trip.ID != "t1" {
		t.Errorf("driver got %+v", driverMsg)
	}

	// Someone connected to another replica: dropped here without error.
	if err := handler(ctx, messaging.Message{RoutingKey: contracts.TripEventCreated, AmqpMessage: contracts.AmqpMessage{OwnerID: "elsewhere", Data: assigned}}); err != nil {
		t.Errorf("message for another replica's user: %v", err)
	}
}
