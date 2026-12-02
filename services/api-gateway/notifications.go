package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	"log"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// notificationKeys are the broker messages the gateway forwards to sockets.
// Each is owned by the user whose socket should get it.
var notificationKeys = []string{
	contracts.TripEventCreated,
	contracts.TripEventDriverAssigned,
	contracts.TripEventNoDriversFound,
	contracts.TripEventCompleted,
	contracts.DriverCmdTripRequest,
	contracts.PaymentEventSessionCreated,
}

// notify forwards one broker message to its owner's socket, in the shape the
// web app reads: {"type": <routing key>, "data": <payload>}. Every gateway
// replica gets every message (messaging.Subscribe); the one holding the
// owner's socket delivers it and the rest drop it.
func notify(conns *connections) messaging.Handler {
	return func(ctx context.Context, msg messaging.Message) error {
		data, err := socketPayload(msg)
		if err != nil {
			log.Printf("%s for %s: %v", msg.RoutingKey, msg.OwnerID, err)
			return nil // a malformed message won't improve on redelivery
		}
		out := contracts.WSMessage{Type: msg.RoutingKey, Data: data}
		var delivered bool
		if msg.RoutingKey == contracts.DriverCmdTripRequest {
			delivered = conns.sendOffer(msg.OwnerID, offeredTripID(msg), trace.SpanContextFromContext(ctx), out)
		} else {
			delivered = conns.send(msg.OwnerID, out)
		}
		// Every replica processes every notification; this says which one had
		// the socket.
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("flagdown.delivered", delivered))
		return nil
	}
}

func offeredTripID(msg messaging.Message) string {
	var offer struct {
		Trip struct {
			ID string `json:"id"`
		} `json:"trip"`
	}
	_ = json.Unmarshal(msg.Data, &offer)
	return offer.Trip.ID
}

// socketPayload picks what the web app expects for each message type. Trip
// events carry {"trip": ...} on the broker, but the rider screen reads the
// trip itself (data.driver on driver_assigned). An offer and a payment
// session are passed through whole; the driver screen reads data.trip.
func socketPayload(msg messaging.Message) (any, error) {
	if msg.RoutingKey == contracts.DriverCmdTripRequest || msg.RoutingKey == contracts.PaymentEventSessionCreated {
		return msg.Data, nil
	}
	var event contracts.TripEventData
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		return nil, err
	}
	return event.Trip, nil
}
