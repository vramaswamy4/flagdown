package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	"log"
)

// notificationKeys are the broker messages the gateway forwards to sockets.
// Each is owned by the user whose socket should get it.
var notificationKeys = []string{
	contracts.TripEventCreated,
	contracts.TripEventDriverAssigned,
	contracts.TripEventNoDriversFound,
	contracts.DriverCmdTripRequest,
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
		conns.send(msg.OwnerID, contracts.WSMessage{Type: msg.RoutingKey, Data: data})
		return nil
	}
}

// socketPayload picks what the web app expects for each message type. Trip
// events carry {"trip": ...} on the broker, but the rider screen reads the
// trip itself (data.driver on driver_assigned). An offer is passed through
// whole; the driver screen reads data.trip.
func socketPayload(msg messaging.Message) (any, error) {
	if msg.RoutingKey == contracts.DriverCmdTripRequest {
		return msg.Data, nil
	}
	var event contracts.TripEventData
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		return nil, err
	}
	return event.Trip, nil
}
