package domain

import (
	"context"
	tripTypes "flagdown/services/trip-service/pkg/types"
	pb "flagdown/shared/proto/trip"
	"flagdown/shared/types"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type TripModel struct {
	ID       primitive.ObjectID
	UserID   string
	Status   string
	RideFare *RideFareModel
	Driver   *pb.TripDriver
}

func (t *TripModel) ToProto() *pb.Trip {
	out := &pb.Trip{
		Id:     t.ID.Hex(),
		UserID: t.UserID,
		Status: t.Status,
		Driver: t.Driver,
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
}

type TripRepository interface {
	CreateTrip(ctx context.Context, trip *TripModel) (*TripModel, error)
	SaveRideFare(ctx context.Context, f *RideFareModel) error

	GetRideFareByID(ctx context.Context, id string) (*RideFareModel, error)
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
