package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// The driver's answer arrives over a WebSocket, which carries no trace
// context. It still has to land in the trace its offer came on, or every ride
// would be two traces.
func TestTheDriversAnswerContinuesTheOffersTrace(t *testing.T) {
	url, broker, conns, _ := gatewayWithBroker(t, newFakeDriverService())
	driver := dialDriver(t, url, "d1")

	tp := sdktrace.NewTracerProvider()
	ctx, offerSpan := tp.Tracer("test").Start(context.Background(), "process driver.cmd.trip_request")
	data, _ := json.Marshal(map[string]any{"trip": map[string]any{"id": "t1", "userID": "rider-1"}, "driver": map[string]any{"id": "d1"}})
	offer := messaging.Message{RoutingKey: contracts.DriverCmdTripRequest, AmqpMessage: contracts.AmqpMessage{OwnerID: "d1", Data: data}}
	if err := notify(conns)(ctx, offer); err != nil {
		t.Fatal(err)
	}
	offerSpan.End()

	var got contracts.WSMessage
	if err := driver.ReadJSON(&got); err != nil || got.Type != contracts.DriverCmdTripRequest {
		t.Fatalf("driver got %+v, %v", got, err)
	}
	_ = driver.WriteJSON(map[string]any{"type": contracts.DriverCmdTripAccept, "data": map[string]any{
		"tripID": "t1", "riderID": "rider-1", "driver": map[string]any{"id": "d1"},
	}})

	accept := receive(t, broker.published, "published accept")
	if want := offerSpan.SpanContext().TraceID(); accept.trace != want {
		t.Errorf("accept published in trace %s, want the offer's %s", accept.trace, want)
	}
}
