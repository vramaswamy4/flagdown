package events

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	pb "flagdown/shared/proto/trip"
	"fmt"
	"log"
)

// Lifecycle is what the consumer needs from the trip service.
type Lifecycle interface {
	RecordOffer(ctx context.Context, tripID, driverID string) error
	AcceptOffer(ctx context.Context, tripID string, driver *pb.TripDriver) (*domain.TripModel, error)
	DeclineOffer(ctx context.Context, tripID, driverID string) error
	MarkNoDriversFound(ctx context.Context, tripID string) error
	CompletePayment(ctx context.Context, tripID string, payment domain.PaymentModel) (*domain.TripModel, error)
}

type Consumer struct {
	broker *messaging.Broker
	trips  Lifecycle
}

func NewConsumer(broker *messaging.Broker, trips Lifecycle) *Consumer {
	return &Consumer{broker: broker, trips: trips}
}

// Run consumes driver_trip_response and trip_payments until ctx is done or
// either consumer fails.
func (c *Consumer) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 2)
	for _, queue := range []string{messaging.DriverTripResponseQueue, messaging.TripPaymentsQueue} {
		go func() { errs <- c.broker.Consume(ctx, queue, c.handle) }()
	}
	err := <-errs
	cancel()
	<-errs
	return err
}

func (c *Consumer) handle(ctx context.Context, msg messaging.Message) error {
	err := c.apply(ctx, msg)
	if errors.Is(err, domain.ErrStaleTransition) {
		// A late or duplicate message. Retrying can't make it apply.
		log.Printf("%s ignored: %v", msg.RoutingKey, err)
		return nil
	}
	return err
}

func (c *Consumer) apply(ctx context.Context, msg messaging.Message) error {
	switch msg.RoutingKey {
	case contracts.DriverCmdTripRequest:
		var data contracts.DriverTripRequestData
		if err := json.Unmarshal(msg.Data, &data); err != nil || data.Trip.GetId() == "" || data.Driver.GetId() == "" {
			return fmt.Errorf("malformed trip request: %s", msg.Data)
		}
		return c.trips.RecordOffer(ctx, data.Trip.GetId(), data.Driver.GetId())

	case contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline:
		var data contracts.DriverTripResponseData
		if err := json.Unmarshal(msg.Data, &data); err != nil || data.TripID == "" || data.Driver.GetId() == "" {
			return fmt.Errorf("malformed %s: %s", msg.RoutingKey, msg.Data)
		}
		if msg.RoutingKey == contracts.DriverCmdTripDecline {
			return c.trips.DeclineOffer(ctx, data.TripID, data.Driver.GetId())
		}
		trip, err := c.trips.AcceptOffer(ctx, data.TripID, data.Driver)
		if err == nil {
			log.Printf("trip %s: driver %s assigned", trip.ID.Hex(), trip.Driver.GetId())
		}
		return err

	case contracts.TripEventNoDriversFound:
		var data contracts.TripEventData
		if err := json.Unmarshal(msg.Data, &data); err != nil || data.Trip.GetId() == "" {
			return fmt.Errorf("malformed no-drivers event: %s", msg.Data)
		}
		return c.trips.MarkNoDriversFound(ctx, data.Trip.GetId())

	case contracts.PaymentEventSuccess:
		var data contracts.PaymentSuccessData
		if err := json.Unmarshal(msg.Data, &data); err != nil || data.TripID == "" || data.SessionID == "" {
			return fmt.Errorf("malformed payment event: %s", msg.Data)
		}
		trip, err := c.trips.CompletePayment(ctx, data.TripID, domain.PaymentModel{
			SessionID: data.SessionID, AmountCents: data.AmountCents, Currency: data.Currency,
		})
		if err == nil {
			log.Printf("trip %s: paid %d %s, completed", trip.ID.Hex(), data.AmountCents, data.Currency)
		}
		return err

	default:
		log.Printf("unexpected routing key %q", msg.RoutingKey)
		return nil
	}
}
