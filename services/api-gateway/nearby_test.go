package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/stream"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Union Square, San Francisco, and points measured from it.
const riderLat, riderLon = 37.7880, -122.4075

func at(id string, lat, lon float64, when time.Time) contracts.DriverPosition {
	return contracts.DriverPosition{DriverID: id, PackageSlug: "sedan", Latitude: lat, Longitude: lon, At: when}
}

func TestRidersSeeTheNearestDriversWithinTheRadius(t *testing.T) {
	n := newNearby()
	now := time.Now()
	n.observe(at("far", 37.8044, -122.2712, now))   // Oakland, about 12 km
	n.observe(at("mid", 37.7793, -122.4193, now))   // Civic Center, about 1.4 km
	n.observe(at("close", 37.7875, -122.4080, now)) // across the square
	cl := &client{}
	n.setRider("r1", cl, riderLat, riderLon)

	got := n.snapshot(now)[cl]
	if len(got) != 2 || got[0].ID != "close" || got[1].ID != "mid" {
		t.Fatalf("got %+v, want close then mid, and not Oakland", got)
	}
	if got[0].Geohash != "9q8yyx1" {
		t.Errorf("geohash = %q", got[0].Geohash)
	}
}

func TestQuietDriversLeaveTheMap(t *testing.T) {
	n := newNearby()
	now := time.Now()
	n.observe(at("quiet", 37.7875, -122.4080, now.Add(-nearbyStaleAfter-time.Second)))
	n.observe(at("live", 37.7876, -122.4081, now))
	cl := &client{}
	n.setRider("r1", cl, riderLat, riderLon)

	got := n.snapshot(now)[cl]
	if len(got) != 1 || got[0].ID != "live" {
		t.Fatalf("got %+v, want only live", got)
	}
}

func TestAnOlderPositionDoesntOverwriteANewerOne(t *testing.T) {
	n := newNearby()
	now := time.Now()
	n.observe(at("d1", 37.7875, -122.4080, now))
	n.observe(at("d1", 37.8044, -122.2712, now.Add(-time.Second))) // a replay
	if p := n.drivers["d1"]; p.Latitude != 37.7875 {
		t.Errorf("replayed position won: %+v", p)
	}
}

func TestNoDriversIsAnEmptyListNotNull(t *testing.T) {
	n := newNearby()
	cl := &client{}
	n.setRider("r1", cl, riderLat, riderLon)
	b, _ := json.Marshal(n.snapshot(time.Now())[cl])
	if string(b) != "[]" {
		t.Errorf("got %s, want []", b)
	}
}

func TestAReplacedRiderSocketKeepsItsLocation(t *testing.T) {
	n := newNearby()
	old, newer := &client{}, &client{}
	n.setRider("r1", old, riderLat, riderLon)
	n.setRider("r1", newer, riderLat, riderLon)
	n.removeRider("r1", old) // the old socket's handler finishing late
	if _, ok := n.snapshot(time.Now())[newer]; !ok {
		t.Error("the old socket's cleanup removed the new one")
	}
}

func TestRiderSocketIsSentNearbyDrivers(t *testing.T) {
	n := newNearby()
	srv := httptest.NewServer(routes(&tripHandlers{}, &wsHandlers{conns: newConnections(), nearby: n}, &opsHandlers{trips: newRecentTrips(), nearby: n}, &webhookHandlers{}))
	t.Cleanup(srv.Close)

	rider, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/riders?userID=r1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rider.Close()
	_ = rider.WriteJSON(map[string]any{
		"type": contracts.DriverCmdLocation,
		"data": map[string]any{"location": map[string]float64{"latitude": riderLat, "longitude": riderLon}},
	})
	n.observe(at("close", 37.7875, -122.4080, time.Now()))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.push(ctx, 20*time.Millisecond)

	_ = rider.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		var msg struct {
			Type string         `json:"type"`
			Data []nearbyDriver `json:"data"`
		}
		if err := rider.ReadJSON(&msg); err != nil {
			t.Fatalf("no nearby drivers pushed: %v", err)
		}
		// The first pushes can race the rider's location message; wait for one
		// that has the driver.
		if msg.Type == contracts.DriverCmdLocation && len(msg.Data) == 1 && msg.Data[0].ID == "close" {
			return
		}
	}
}

// Against a real broker: positions produced to the topic reach the map.
func TestFollowReadsTheLocationStream(t *testing.T) {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("KAFKA_BROKERS not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := fmt.Sprintf("flagdown.test.nearby.%d", time.Now().UnixNano())
	producer, err := stream.Connect(ctx, brokers, kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := stream.EnsureTopic(ctx, producer, topic, 3); err != nil {
		t.Fatal(err)
	}

	consumer, err := stream.Connect(ctx, brokers, kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	n := newNearby()
	go n.follow(ctx, consumer)

	value, _ := json.Marshal(at("d1", 37.7875, -122.4080, time.Now()))
	if err := producer.ProduceSync(ctx, &kgo.Record{Key: []byte("d1"), Value: value}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	for ctx.Err() == nil {
		n.mu.Lock()
		_, ok := n.drivers["d1"]
		n.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("position never reached the map")
}
