package contracts

import (
	"encoding/json"
	pb "flagdown/shared/proto/trip"
)

// AmqpMessage is the envelope for every message on the broker. OwnerID is the
// user the message concerns, so the gateway can find their WebSocket without
// the publisher knowing sockets exist. Data is embedded JSON rather than
// []byte, which encoding/json would base64-encode into something unreadable
// in RabbitMQ's management UI.
type AmqpMessage struct {
	OwnerID string          `json:"ownerId"`
	Data    json.RawMessage `json:"data"`
}

// TripEventData is the payload of trip.event.* messages.
type TripEventData struct {
	Trip *pb.Trip `json:"trip"`
}

// DriverTripRequestData is the payload of driver.cmd.trip_request: a trip
// offered to one driver. The message's owner is that driver.
type DriverTripRequestData struct {
	Trip   *pb.Trip       `json:"trip"`
	Driver *pb.TripDriver `json:"driver"`
}

// DriverTripResponseData is the payload of driver.cmd.trip_accept and
// driver.cmd.trip_decline, in the shape the web app's driver screen sends it.
type DriverTripResponseData struct {
	TripID  string         `json:"tripID"`
	RiderID string         `json:"riderID"`
	Driver  *pb.TripDriver `json:"driver"`
}

// Routing keys - using consistent event/command patterns
const (
	// Trip events (trip.event.*)
	TripEventCreated             = "trip.event.created"
	TripEventDriverAssigned      = "trip.event.driver_assigned"
	TripEventNoDriversFound      = "trip.event.no_drivers_found"
	TripEventDriverNotInterested = "trip.event.driver_not_interested"

	// Driver commands (driver.cmd.*)
	DriverCmdTripRequest = "driver.cmd.trip_request"
	DriverCmdTripAccept  = "driver.cmd.trip_accept"
	DriverCmdTripDecline = "driver.cmd.trip_decline"
	DriverCmdLocation    = "driver.cmd.location"
	DriverCmdRegister    = "driver.cmd.register"

	// Payment events (payment.event.*)
	PaymentEventSessionCreated = "payment.event.session_created"
	PaymentEventSuccess        = "payment.event.success"
	PaymentEventFailed         = "payment.event.failed"
	PaymentEventCancelled      = "payment.event.cancelled"

	// Payment commands (payment.cmd.*)
	PaymentCmdCreateSession = "payment.cmd.create_session"
)
