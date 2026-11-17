package events

import (
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	pb "flagdown/shared/proto/trip"
	"testing"
)

func tripEvent(t *testing.T, trip *pb.Trip) contracts.AmqpMessage {
	t.Helper()
	data, err := json.Marshal(contracts.TripEventData{Trip: trip})
	if err != nil {
		t.Fatal(err)
	}
	return contracts.AmqpMessage{OwnerID: "rider-1", Data: data}
}

func sedanTrip() *pb.Trip {
	return &pb.Trip{
		Id:         "t1",
		UserID:     "rider-1",
		SelectFare: &pb.RideFare{PackageSlug: "sedan"},
		Route: &pb.Route{Geometry: []*pb.Geometry{{Coordinates: []*pb.Coordinate{
			{Latitude: 37.269994, Longitude: -121.906727},
			{Latitude: 37.317907, Longitude: -121.919573},
		}}}},
	}
}

func TestParseTripCreated(t *testing.T) {
	req, err := parseTripCreated(tripEvent(t, sedanTrip()))
	if err != nil {
		t.Fatal(err)
	}
	if req.TripID != "t1" || req.RiderID != "rider-1" || req.PackageSlug != "sedan" {
		t.Errorf("got %+v", req)
	}
	if req.Pickup.Latitude != 37.269994 || req.Pickup.Longitude != -121.906727 {
		t.Errorf("pickup = %+v, want the route's first point", req.Pickup)
	}
}

func TestParseTripCreatedRejectsIncompleteTrips(t *testing.T) {
	noRoute := sedanTrip()
	noRoute.Route = nil
	noPackage := sedanTrip()
	noPackage.SelectFare = nil
	emptyRoute := sedanTrip()
	emptyRoute.Route.Geometry[0].Coordinates = nil

	for name, trip := range map[string]*pb.Trip{"no route": noRoute, "no package": noPackage, "empty route": emptyRoute} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseTripCreated(tripEvent(t, trip)); !errors.Is(err, errIncompleteTrip) {
				t.Errorf("got %v, want errIncompleteTrip", err)
			}
		})
	}

	if _, err := parseTripCreated(contracts.AmqpMessage{Data: json.RawMessage(`"just a string"`)}); err == nil {
		t.Error("decoded a payload that isn't a trip event")
	}
}
