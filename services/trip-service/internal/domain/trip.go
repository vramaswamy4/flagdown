package domain

import (
	"context"
	"errors"
	tripTypes "flagdown/services/trip-service/pkg/types"
	pb "flagdown/shared/proto/trip"
	"flagdown/shared/types"
	"fmt"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// A trip's lifecycle. The trip service is the only place it changes:
//
//	pending ──offer──▶ offered ──accept──▶ driver_assigned ──paid──▶ completed
//	   ▲                  │
//	   └─decline/timeout──┘
//	pending ──no drivers left──▶ no_drivers_found
//
// There is no in-ride phase: the rider pays once a driver is assigned, and
// that payment is the trip's last step.
const (
	StatusPending        = "pending" // looking for a driver
	StatusOffered        = "offered" // waiting for one driver's answer
	StatusDriverAssigned = "driver_assigned"
	StatusNoDriversFound = "no_drivers_found"
	StatusCompleted      = "completed" // paid
)

// ErrStaleTransition means a message no longer applies to the trip: an answer
// to an offer that already timed out, a duplicate accept, an offer for a trip
// that's already assigned. With at-least-once delivery these are expected and
// are ignored, not retried.
var ErrStaleTransition = errors.New("stale trip transition")

type TripModel struct {
	ID       primitive.ObjectID `bson:"_id"`
	UserID   string             `bson:"userID"`
	Status   string             `bson:"status"`
	RideFare *RideFareModel     `bson:"rideFare"`
	Driver   *pb.TripDriver     `bson:"driver,omitempty"`

	OfferedDriverID   string    `bson:"offeredDriverID,omitempty"`
	OfferedAt         time.Time `bson:"offeredAt"`
	DeclinedDriverIDs []string  `bson:"declinedDriverIDs,omitempty"`

	Payment *PaymentModel `bson:"payment,omitempty"`
}

// PaymentModel is the Stripe payment that completed a trip, as Stripe's
// webhook reported it.
type PaymentModel struct {
	SessionID   string    `bson:"sessionID"`
	AmountCents int64     `bson:"amountCents"`
	Currency    string    `bson:"currency"`
	PaidAt      time.Time `bson:"paidAt"`
}

func (t *TripModel) RecordOffer(driverID string, at time.Time) error {
	if t.Status != StatusPending {
		return fmt.Errorf("%w: offer to %s while %s", ErrStaleTransition, driverID, t.Status)
	}
	t.Status = StatusOffered
	t.OfferedDriverID = driverID
	t.OfferedAt = at
	return nil
}

func (t *TripModel) Accept(driver *pb.TripDriver) error {
	if t.Status != StatusOffered || t.OfferedDriverID != driver.GetId() {
		return fmt.Errorf("%w: accept from %s while %s to %q", ErrStaleTransition, driver.GetId(), t.Status, t.OfferedDriverID)
	}
	t.Status = StatusDriverAssigned
	t.Driver = driver
	return nil
}

// Decline covers both an explicit decline and an offer that timed out.
func (t *TripModel) Decline(driverID string) error {
	if t.Status != StatusOffered || t.OfferedDriverID != driverID {
		return fmt.Errorf("%w: decline from %s while %s to %q", ErrStaleTransition, driverID, t.Status, t.OfferedDriverID)
	}
	t.Status = StatusPending
	t.DeclinedDriverIDs = append(t.DeclinedDriverIDs, driverID)
	t.OfferedDriverID = ""
	t.OfferedAt = time.Time{}
	return nil
}

func (t *TripModel) MarkNoDriversFound() error {
	if t.Status != StatusPending {
		return fmt.Errorf("%w: no drivers found while %s", ErrStaleTransition, t.Status)
	}
	t.Status = StatusNoDriversFound
	return nil
}

// Complete records the payment and ends the trip. Only an assigned trip can be
// paid for: Checkout sessions are opened on assignment.
func (t *TripModel) Complete(p PaymentModel) error {
	if t.Status != StatusDriverAssigned {
		return fmt.Errorf("%w: payment %s while %s", ErrStaleTransition, p.SessionID, t.Status)
	}
	t.Status = StatusCompleted
	t.Payment = &p
	return nil
}

func (t *TripModel) ToProto() *pb.Trip {
	out := &pb.Trip{
		Id:                t.ID.Hex(),
		UserID:            t.UserID,
		Status:            t.Status,
		Driver:            t.Driver,
		DeclinedDriverIDs: slices.Clone(t.DeclinedDriverIDs),
	}
	if t.RideFare != nil {
		out.SelectFare = t.RideFare.ToProto()
		if t.RideFare.Route != nil && len(t.RideFare.Route.Routes) > 0 {
			out.Route = t.RideFare.Route.ToProto()
		}
	}
	return out
}

// EventPublisher announces what happened to trips. The service layer calls it
// without knowing a broker exists.
type EventPublisher interface {
	TripCreated(ctx context.Context, trip *TripModel) error
	DriverAssigned(ctx context.Context, trip *TripModel) error
	DriverNotInterested(ctx context.Context, trip *TripModel) error
	TripCompleted(ctx context.Context, trip *TripModel) error
}

type TripRepository interface {
	CreateTrip(ctx context.Context, trip *TripModel) (*TripModel, error)
	SaveRideFare(ctx context.Context, f *RideFareModel) error
	GetRideFareByID(ctx context.Context, id string) (*RideFareModel, error)

	GetTrip(ctx context.Context, id string) (*TripModel, error)
	// UpdateTrip applies change to the stored trip atomically and returns the
	// result. If change returns an error, nothing is stored. This is the only
	// way a trip changes, so two messages about one trip can't both read the
	// old state and overwrite each other.
	UpdateTrip(ctx context.Context, id string, change func(*TripModel) error) (*TripModel, error)
	// ExpiredOffers lists trips whose offer was made before cutoff and is still
	// unanswered.
	ExpiredOffers(ctx context.Context, cutoff time.Time) ([]*TripModel, error)
}

type TripService interface {
	CreateTrip(ctx context.Context, fare *RideFareModel) (*TripModel, error)
	GetRoute(ctx context.Context, pickup *types.Coordinate, destination *types.Coordinate) (*tripTypes.OsrmApiResponse, error)
	EstimatePackagesPriceWithRoute(route *tripTypes.OsrmApiResponse) []*RideFareModel
	GenerateTripFares(
		ctx context.Context,
		fares []*RideFareModel,
		userID string,
		route *tripTypes.OsrmApiResponse,
	) ([]*RideFareModel, error)
	GetAndValidateFare(ctx context.Context, fareID, userID string) (*RideFareModel, error)
}
