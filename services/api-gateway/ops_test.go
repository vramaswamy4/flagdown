package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	tripPb "flagdown/shared/proto/trip"
	"flagdown/shared/stream"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func tripEvent(t *testing.T, key, id string, at time.Time, driver string) messaging.Message {
	t.Helper()
	trip := &tripPb.Trip{
		Id: id, UserID: "rider-1", SelectFare: &tripPb.RideFare{PackageSlug: "sedan"},
		Route: &tripPb.Route{Geometry: []*tripPb.Geometry{{Coordinates: []*tripPb.Coordinate{
			{Latitude: 37.78, Longitude: -122.41}, {Latitude: 37.79, Longitude: -122.40},
		}}}},
	}
	if driver != "" {
		trip.Driver = &tripPb.TripDriver{Id: driver}
	}
	data, _ := json.Marshal(contracts.TripEventData{Trip: trip})
	return messaging.Message{RoutingKey: key, PublishedAt: at, AmqpMessage: contracts.AmqpMessage{OwnerID: "rider-1", Data: data}}
}

func TestRecentTripsFollowTheTripsEvents(t *testing.T) {
	rt := newRecentTrips()
	ctx := context.Background()
	t0 := time.Now().Add(-10 * time.Minute)

	_ = rt.record(ctx, tripEvent(t, contracts.TripEventCreated, "t1", t0, ""))
	_ = rt.record(ctx, tripEvent(t, contracts.TripEventCreated, "t2", t0.Add(time.Minute), ""))
	_ = rt.record(ctx, tripEvent(t, contracts.TripEventDriverAssigned, "t1", t0.Add(2*time.Second), "d1"))
	_ = rt.record(ctx, tripEvent(t, contracts.TripEventNoDriversFound, "t2", t0.Add(70*time.Second), ""))
	_ = rt.record(ctx, tripEvent(t, contracts.DriverCmdTripRequest, "t3", t0, "")) // not a trip event

	got := rt.since(t0)
	if len(got) != 2 || got[0].ID != "t2" || got[1].ID != "t1" {
		t.Fatalf("got %+v, want t2 then t1", got)
	}
	t1 := got[1]
	if t1.Status != "assigned" || t1.DriverID != "d1" || t1.AssignedAt == nil || !t1.RequestedAt.Equal(t0) {
		t.Errorf("t1 = %+v", t1)
	}
	if t1.Pickup == nil || t1.Pickup.Latitude != 37.78 || len(t1.Route) != 2 || t1.PackageSlug != "sedan" {
		t.Errorf("t1 route = %+v pickup %+v", t1.Route, t1.Pickup)
	}
	if got[0].Status != "no_drivers" {
		t.Errorf("t2 status = %s", got[0].Status)
	}
	if later := rt.since(t0.Add(30 * time.Second)); len(later) != 1 || later[0].ID != "t2" {
		t.Errorf("since 30s in: %+v", later)
	}
}

func TestRecentTripsAreCapped(t *testing.T) {
	rt := newRecentTrips()
	start := time.Now().Add(-time.Hour)
	for i := range maxRecentTrips + 5 {
		_ = rt.record(context.Background(), tripEvent(t, contracts.TripEventCreated, fmt.Sprint("t", i), start.Add(time.Duration(i)*time.Second), ""))
	}
	if n := len(rt.since(start)); n != maxRecentTrips {
		t.Errorf("kept %d trips, want %d", n, maxRecentTrips)
	}
	if _, ok := rt.get("t0"); ok {
		t.Error("the oldest trip wasn't dropped")
	}
}

func TestReplayNeedsAKnownAssignedTrip(t *testing.T) {
	rt := newRecentTrips()
	_ = rt.record(context.Background(), tripEvent(t, contracts.TripEventCreated, "t1", time.Now(), ""))
	mux := http.NewServeMux()
	h := &opsHandlers{trips: rt}
	mux.HandleFunc("GET /ops/trips/{id}/replay", h.replayTrip)

	for path, want := range map[string]int{"/ops/trips/nope/replay": 404, "/ops/trips/t1/replay": 409} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != want {
			t.Errorf("%s: %d, want %d", path, rec.Code, want)
		}
	}
}

// Against a real broker: positions on either side of the window, and another
// driver's, are left out; the result is in time order.
func TestReplayReadsOneDriversWindowFromKafka(t *testing.T) {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("KAFKA_BROKERS not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := fmt.Sprintf("flagdown.test.replay.%d", time.Now().UnixNano())
	cl, err := stream.Connect(ctx, brokers, kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := stream.EnsureTopic(ctx, cl, topic, 3); err != nil {
		t.Fatal(err)
	}

	base := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	produce := func(driver string, minute int) {
		at := base.Add(time.Duration(minute) * time.Minute)
		value, _ := json.Marshal(contracts.DriverPosition{DriverID: driver, PackageSlug: "sedan", Latitude: float64(minute), Longitude: -122, At: at})
		// The record's own timestamp is what Kafka's time index uses.
		if err := cl.ProduceSync(ctx, &kgo.Record{Key: []byte(driver), Value: value, Timestamp: at}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	for m := 0; m < 10; m++ {
		produce("d1", m)
		produce("d2", m)
	}

	replayer := &kafkaReplayer{brokers: brokers, admin: cl, topic: topic}
	got, err := replayer.Replay(ctx, "d1", base.Add(3*time.Minute), base.Add(6*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var minutes []float64
	for _, p := range got {
		if p.DriverID != "d1" {
			t.Fatalf("got another driver's position: %+v", p)
		}
		minutes = append(minutes, p.Latitude)
	}
	if fmt.Sprint(minutes) != "[3 4 5 6]" {
		t.Errorf("replayed minutes %v, want [3 4 5 6]", minutes)
	}

	none, err := replayer.Replay(ctx, "d1", base.Add(2*time.Hour), base.Add(3*time.Hour))
	if err != nil || len(none) != 0 {
		t.Errorf("a window after the last record: %v, %v", none, err)
	}
}
