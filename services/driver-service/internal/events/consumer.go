// Package events consumes the broker messages the driver service acts on.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	tripPb "flagdown/shared/proto/trip"
	"fmt"
	"log"
	"time"
)

// Matcher is what the consumer needs from the driver service.
type Matcher interface {
	Match(ctx context.Context, packageSlug string, pickup domain.Location, radiusMeters float64, exclude []string) (*domain.Driver, error)
	Release(ctx context.Context, driverID string) error
}

type Publisher interface {
	Publish(ctx context.Context, routingKey string, msg contracts.AmqpMessage) error
}

type TripConsumer struct {
	broker       *messaging.Broker
	publisher    Publisher
	matcher      Matcher
	radiusMeters float64
}

func NewTripConsumer(broker *messaging.Broker, matcher Matcher, radiusMeters float64) *TripConsumer {
	return &TripConsumer{broker: broker, publisher: broker, matcher: matcher, radiusMeters: radiusMeters}
}

// Run consumes find_available_drivers until ctx is done.
func (c *TripConsumer) Run(ctx context.Context) error {
	return c.broker.Consume(ctx, messaging.FindAvailableDriversQueue, c.handle)
}

// handle matches a trip when it's created, and again after a driver declines
// or lets the offer time out. The trip carries every driver who has said no,
// so the service keeps no memory of a trip between messages.
func (c *TripConsumer) handle(ctx context.Context, msg messaging.Message) error {
	req, err := parseTrip(msg.AmqpMessage)
	if err != nil {
		return err
	}

	if msg.RoutingKey == contracts.TripEventDriverNotInterested && len(req.Declined) > 0 {
		// The last driver to decline was claimed for this trip; free them.
		last := req.Declined[len(req.Declined)-1]
		if err := c.matcher.Release(ctx, last); err != nil {
			return fmt.Errorf("release driver %s: %w", last, err)
		}
	}

	driver, err := c.matcher.Match(ctx, req.PackageSlug, req.Pickup, c.radiusMeters, req.Declined)
	if err != nil {
		return err
	}

	if driver == nil {
		matches.WithLabelValues("no_drivers").Inc()
		log.Printf("trip %s: no %s drivers left within %.0f m", req.Trip.GetId(), req.PackageSlug, c.radiusMeters)
		data, _ := json.Marshal(contracts.TripEventData{Trip: req.Trip})
		return c.publisher.Publish(ctx, contracts.TripEventNoDriversFound, contracts.AmqpMessage{OwnerID: req.RiderID, Data: data})
	}

	data, _ := json.Marshal(contracts.DriverTripRequestData{Trip: req.Trip, Driver: &tripPb.TripDriver{
		Id:             driver.ID,
		Name:           driver.Name,
		ProfilePicture: driver.ProfilePicture,
		CarPlate:       driver.CarPlate,
	}})
	if err := c.publisher.Publish(ctx, contracts.DriverCmdTripRequest, contracts.AmqpMessage{OwnerID: driver.ID, Data: data}); err != nil {
		// The offer never went out, so the driver shouldn't stay claimed.
		_ = c.matcher.Release(ctx, driver.ID)
		return fmt.Errorf("offer trip %s to %s: %w", req.Trip.GetId(), driver.ID, err)
	}
	log.Printf("trip %s: offered to %s (%s)", req.Trip.GetId(), driver.ID, driver.Name)
	matches.WithLabelValues("offered").Inc()
	// The first offer of a new trip: how long the rider waited for matching,
	// from the trip service announcing the trip to the offer going out.
	if msg.RoutingKey == contracts.TripEventCreated && !msg.PublishedAt.IsZero() {
		matchLatency.Observe(time.Since(msg.PublishedAt).Seconds())
	}
	return nil
}

// tripRequest is what matching needs from a trip event.
type tripRequest struct {
	Trip        *tripPb.Trip
	RiderID     string
	PackageSlug string
	Pickup      domain.Location
	Declined    []string
}

var errIncompleteTrip = errors.New("trip event is missing the trip, its package or its route")

func parseTrip(msg contracts.AmqpMessage) (tripRequest, error) {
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
		Trip:        trip,
		RiderID:     msg.OwnerID,
		PackageSlug: trip.GetSelectFare().GetPackageSlug(),
		Pickup:      domain.Location{Latitude: start.GetLatitude(), Longitude: start.GetLongitude()},
		Declined:    trip.GetDeclinedDriverIDs(),
	}, nil
}
