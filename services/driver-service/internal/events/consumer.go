// Package events consumes the broker messages the driver service acts on.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	"fmt"
	"log"
)

type TripConsumer struct {
	broker *messaging.Broker
}

func NewTripConsumer(broker *messaging.Broker) *TripConsumer {
	return &TripConsumer{broker: broker}
}

// Run consumes find_available_drivers until ctx is done.
func (c *TripConsumer) Run(ctx context.Context) error {
	return c.broker.Consume(ctx, messaging.FindAvailableDriversQueue, c.handleTripCreated)
}

func (c *TripConsumer) handleTripCreated(ctx context.Context, msg messaging.Message) error {
	req, err := parseTripCreated(msg.AmqpMessage)
	if err != nil {
		return err
	}
	log.Printf("trip %s: rider %s needs a %s driver near %.5f,%.5f",
		req.TripID, req.RiderID, req.PackageSlug, req.Pickup.Latitude, req.Pickup.Longitude)
	return nil
}

// tripRequest is what matching needs from a trip.event.created message.
type tripRequest struct {
	TripID      string
	RiderID     string
	PackageSlug string
	Pickup      domain.Location
}

var errIncompleteTrip = errors.New("trip event is missing the trip, its package or its route")

func parseTripCreated(msg contracts.AmqpMessage) (tripRequest, error) {
	var data contracts.TripEventData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		return tripRequest{}, fmt.Errorf("decode trip event: %w", err)
	}

	trip := data.Trip
	geometry := trip.GetRoute().GetGeometry()
	if trip.GetId() == "" || trip.GetSelectFare().GetPackageSlug() == "" ||
		len(geometry) == 0 || len(geometry[0].GetCoordinates()) == 0 {
		return tripRequest{}, errIncompleteTrip
	}

	// The route starts where OSRM snapped the rider's pin to the road, which is
	// where a driver actually has to go.
	start := geometry[0].GetCoordinates()[0]
	return tripRequest{
		TripID:      trip.GetId(),
		RiderID:     msg.OwnerID,
		PackageSlug: trip.GetSelectFare().GetPackageSlug(),
		Pickup:      domain.Location{Latitude: start.GetLatitude(), Longitude: start.GetLongitude()},
	}, nil
}
