package events

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/services/driver-service/internal/index"
	"flagdown/services/driver-service/internal/service"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	pb "flagdown/shared/proto/trip"
	"testing"
)

var ctx = context.Background()

type published struct {
	key string
	msg contracts.AmqpMessage
}

type fakePublisher struct {
	sent []published
	err  error
}

func (f *fakePublisher) Publish(ctx context.Context, key string, msg contracts.AmqpMessage) error {
	if f.err != nil {
		return f.err
	}
	f.sent = append(f.sent, published{key, msg})
	return nil
}

// A trip in San Jose; its route's first point is the pickup.
func sedanTrip(declined ...string) *pb.Trip {
	return &pb.Trip{
		Id:                "t1",
		UserID:            "rider-1",
		SelectFare:        &pb.RideFare{PackageSlug: "sedan"},
		DeclinedDriverIDs: declined,
		Route: &pb.Route{Geometry: []*pb.Geometry{{Coordinates: []*pb.Coordinate{
			{Latitude: 37.269994, Longitude: -121.906727},
			{Latitude: 37.317907, Longitude: -121.919573},
		}}}},
	}
}

func event(t *testing.T, key string, trip *pb.Trip) messaging.Message {
	t.Helper()
	data, err := json.Marshal(contracts.TripEventData{Trip: trip})
	if err != nil {
		t.Fatal(err)
	}
	return messaging.Message{RoutingKey: key, AmqpMessage: contracts.AmqpMessage{OwnerID: "rider-1", Data: data}}
}

// fleet puts two sedan drivers near the pickup (near is closer) and one SUV
// right on top of it, and returns a consumer over them.
func fleet(t *testing.T) (*TripConsumer, *fakePublisher, *service.Service) {
	t.Helper()
	idx := index.NewMemory()
	svc := service.New(idx)
	for id, loc := range map[string]domain.Location{
		"near": {Latitude: 37.2705, Longitude: -121.9070},
		"far":  {Latitude: 37.2800, Longitude: -121.9100},
	} {
		if _, err := svc.Register(ctx, id, "sedan"); err != nil {
			t.Fatal(err)
		}
		if _, err := idx.UpdateLocation(ctx, id, loc); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = svc.Register(ctx, "suv", "suv")
	_, _ = idx.UpdateLocation(ctx, "suv", domain.Location{Latitude: 37.269994, Longitude: -121.906727})

	pub := &fakePublisher{}
	return &TripConsumer{publisher: pub, matcher: svc, radiusMeters: 10000}, pub, svc
}

func offeredTo(t *testing.T, p published) string {
	t.Helper()
	if p.key != contracts.DriverCmdTripRequest {
		t.Fatalf("published %s, want a trip request", p.key)
	}
	var data contracts.DriverTripRequestData
	if err := json.Unmarshal(p.msg.Data, &data); err != nil {
		t.Fatal(err)
	}
	if p.msg.OwnerID != data.Driver.GetId() || data.Trip.GetId() != "t1" || data.Driver.GetName() == "" {
		t.Errorf("offer = owner %q, %+v", p.msg.OwnerID, data)
	}
	return data.Driver.GetId()
}

func TestNewTripIsOfferedToTheNearestDriverOfItsPackage(t *testing.T) {
	c, pub, _ := fleet(t)

	if err := c.handle(ctx, event(t, contracts.TripEventCreated, sedanTrip())); err != nil {
		t.Fatal(err)
	}
	if len(pub.sent) != 1 || offeredTo(t, pub.sent[0]) != "near" {
		t.Fatalf("sent %+v, want one offer to near (the SUV is closer but the wrong package)", pub.sent)
	}
}

func TestDeclineFreesTheDriverAndOffersTheNextOne(t *testing.T) {
	c, pub, _ := fleet(t)
	_ = c.handle(ctx, event(t, contracts.TripEventCreated, sedanTrip()))

	// "near" declined; the trip service sends the trip back with them excluded.
	if err := c.handle(ctx, event(t, contracts.TripEventDriverNotInterested, sedanTrip("near"))); err != nil {
		t.Fatal(err)
	}
	if offeredTo(t, pub.sent[1]) != "far" {
		t.Fatal("second offer didn't go to the next-nearest driver")
	}

	// "near" is available to other trips again.
	other := sedanTrip()
	other.Id = "t2"
	_ = c.handle(ctx, event(t, contracts.TripEventCreated, other))
	var data contracts.DriverTripRequestData
	_ = json.Unmarshal(pub.sent[2].msg.Data, &data)
	if data.Driver.GetId() != "near" {
		t.Errorf("t2 offered to %q, want near, released by the decline", data.Driver.GetId())
	}
}

func TestRunningOutOfDriversTellsTheRider(t *testing.T) {
	c, pub, _ := fleet(t)

	if err := c.handle(ctx, event(t, contracts.TripEventDriverNotInterested, sedanTrip("near", "far"))); err != nil {
		t.Fatal(err)
	}
	if len(pub.sent) != 1 || pub.sent[0].key != contracts.TripEventNoDriversFound || pub.sent[0].msg.OwnerID != "rider-1" {
		t.Fatalf("sent %+v, want no_drivers_found to the rider", pub.sent)
	}
}

// Two trips arriving together must not get the same driver.
func TestAClaimedDriverIsntOfferedTwice(t *testing.T) {
	c, pub, _ := fleet(t)

	first, second := sedanTrip(), sedanTrip()
	second.Id = "t2"
	_ = c.handle(ctx, event(t, contracts.TripEventCreated, first))
	_ = c.handle(ctx, event(t, contracts.TripEventCreated, second))

	var a, b contracts.DriverTripRequestData
	_ = json.Unmarshal(pub.sent[0].msg.Data, &a)
	_ = json.Unmarshal(pub.sent[1].msg.Data, &b)
	if a.Driver.GetId() == b.Driver.GetId() {
		t.Fatalf("both trips offered to %s", a.Driver.GetId())
	}
}

func TestFailedOfferReleasesTheDriver(t *testing.T) {
	c, pub, svc := fleet(t)
	pub.err = errors.New("broker gone")

	if err := c.handle(ctx, event(t, contracts.TripEventCreated, sedanTrip())); err == nil {
		t.Fatal("want the publish error back")
	}
	if d, _ := svc.Match(ctx, "sedan", domain.Location{Latitude: 37.269994, Longitude: -121.906727}, 10000, nil); d == nil || d.ID != "near" {
		t.Errorf("near still claimed after an offer that never went out: matched %+v", d)
	}
}

func TestParseTripRejectsIncompleteTrips(t *testing.T) {
	noRoute := sedanTrip()
	noRoute.Route = nil
	noPackage := sedanTrip()
	noPackage.SelectFare = nil

	for name, trip := range map[string]*pb.Trip{"no route": noRoute, "no package": noPackage} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseTrip(event(t, contracts.TripEventCreated, trip).AmqpMessage); !errors.Is(err, errIncompleteTrip) {
				t.Errorf("got %v, want errIncompleteTrip", err)
			}
		})
	}
}
