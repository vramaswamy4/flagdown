package service

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	tripTypes "flagdown/services/trip-service/pkg/types"
	"testing"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// fakePublisher records events per routing key.
type fakePublisher struct {
	created, assigned, notInterested, completed []*domain.TripModel
	err                                         error
}

func (f *fakePublisher) TripCreated(ctx context.Context, trip *domain.TripModel) error {
	f.created = append(f.created, trip)
	return f.err
}

func (f *fakePublisher) DriverAssigned(ctx context.Context, trip *domain.TripModel) error {
	if f.err != nil {
		return f.err
	}
	f.assigned = append(f.assigned, trip)
	return nil
}

func (f *fakePublisher) DriverNotInterested(ctx context.Context, trip *domain.TripModel) error {
	f.notInterested = append(f.notInterested, trip)
	return f.err
}

func (f *fakePublisher) TripCompleted(ctx context.Context, trip *domain.TripModel) error {
	if f.err != nil {
		return f.err
	}
	f.completed = append(f.completed, trip)
	return nil
}

func sedanFare() *domain.RideFareModel {
	return &domain.RideFareModel{
		ID: primitive.NewObjectID(), UserID: "rider-1", PackageSlug: "sedan", TotalPriceInCents: 1606,
		Route: &tripTypes.OsrmApiResponse{Routes: []tripTypes.OsrmRoute{{
			Distance: 6714.2, Duration: 596.9,
			Geometry: tripTypes.OsrmGeometry{Coordinates: [][]float64{{-121.906727, 37.269994}, {-121.919573, 37.317907}}},
		}}},
	}
}

func TestCreateTripAnnouncesTheTrip(t *testing.T) {
	events := &fakePublisher{}
	svc := &service{repo: &fakeRepo{fares: map[string]*domain.RideFareModel{}}, events: events}

	trip, err := svc.CreateTrip(context.Background(), sedanFare())
	if err != nil {
		t.Fatal(err)
	}
	if len(events.created) != 1 || events.created[0].ID != trip.ID {
		t.Fatalf("published %v, want exactly the created trip", events.created)
	}
	if trip.Status != "pending" || trip.UserID != "rider-1" {
		t.Errorf("trip = %+v", trip)
	}
}

func TestCreateTripFailsWhenItCantBeAnnounced(t *testing.T) {
	brokerDown := errors.New("connection closed")
	svc := &service{repo: &fakeRepo{fares: map[string]*domain.RideFareModel{}}, events: &fakePublisher{err: brokerDown}}

	if _, err := svc.CreateTrip(context.Background(), sedanFare()); !errors.Is(err, brokerDown) {
		t.Fatalf("got %v, want the publish error", err)
	}
}

// The event carries the trip in the shape the driver service and web app read:
// the chosen package, and the route whose first point is the pickup.
func TestTripProtoCarriesPackageAndPickup(t *testing.T) {
	trip := &domain.TripModel{ID: primitive.NewObjectID(), UserID: "rider-1", Status: "pending", RideFare: sedanFare()}

	pb := trip.ToProto()
	if pb.GetSelectFare().GetPackageSlug() != "sedan" || pb.GetUserID() != "rider-1" || pb.GetId() != trip.ID.Hex() {
		t.Errorf("trip proto = %v", pb)
	}
	pickup := pb.GetRoute().GetGeometry()[0].GetCoordinates()[0]
	if pickup.GetLatitude() != 37.269994 || pickup.GetLongitude() != -121.906727 {
		t.Errorf("pickup = %v", pickup)
	}
}
