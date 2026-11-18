package geo

import (
	"context"
	"flagdown/shared/contracts"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var ctx = context.Background()

// Needs a Redis. CI runs one; locally `tilt up` port-forwards the cluster's:
//
//	REDIS_ADDR=localhost:6379 go test ./shared/geo/
//
// Tests use database 15 and flush it, so they never touch the dev index (0).
func newStore(t *testing.T) *Store {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 15})
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.FlushDB(ctx); rdb.Close() })
	return NewStore(rdb)
}

// Around Union Square, San Francisco.
const riderLat, riderLon = 37.7880, -122.4075

func online(t *testing.T, s *Store, id, pkg string, lat, lon float64) {
	t.Helper()
	if err := s.Register(ctx, Identity{ID: id, Name: "Driver " + id, CarPlate: "7ABC" + id, PackageSlug: pkg}); err != nil {
		t.Fatal(err)
	}
	report(t, s, id, pkg, lat, lon, time.Now())
}

func report(t *testing.T, s *Store, id, pkg string, lat, lon float64, at time.Time) bool {
	t.Helper()
	ok, err := s.RecordPosition(ctx, contracts.DriverPosition{DriverID: id, PackageSlug: pkg, Latitude: lat, Longitude: lon, At: at})
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func ids(n []Nearby) string {
	out := make([]string, len(n))
	for i, d := range n {
		out[i] = d.ID
	}
	return fmt.Sprint(out)
}

func TestNearestByPackageAndDistance(t *testing.T) {
	s := newStore(t)
	online(t, s, "far", "sedan", 37.7700, -122.4200)  // ~2.3 km
	online(t, s, "near", "sedan", 37.7885, -122.4080) // ~70 m
	online(t, s, "mid", "sedan", 37.7800, -122.4100)  // ~0.9 km
	online(t, s, "suv", "suv", 37.7880, -122.4075)    // on top of the rider, wrong package
	online(t, s, "oak", "sedan", 37.8044, -122.2712)  // Oakland, ~12 km

	got, err := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10)
	if err != nil {
		t.Fatal(err)
	}
	if ids(got) != "[near mid far]" {
		t.Errorf("got %s, want [near mid far]", ids(got))
	}
	if got[0].Name != "Driver near" || got[0].CarPlate != "7ABCnear" || got[0].DistanceMeters > 100 {
		t.Errorf("closest = %+v", got[0])
	}
	if one, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 1); ids(one) != "[near]" {
		t.Errorf("limit 1: got %s", ids(one))
	}
}

// Replaying the stream (after a consumer crash, say) must leave the same
// index: a position write overwrites, it never duplicates.
func TestRecordingIsIdempotent(t *testing.T) {
	s := newStore(t)
	online(t, s, "d1", "sedan", 37.7885, -122.4080)
	for i := 0; i < 5; i++ {
		report(t, s, "d1", "sedan", 37.7885, -122.4080, time.Now())
	}
	if got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10); ids(got) != "[d1]" {
		t.Errorf("after replays: %s, want one d1", ids(got))
	}

	// A later position moves the driver rather than adding a second one.
	report(t, s, "d1", "sedan", 37.7700, -122.4200, time.Now())
	got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10)
	if len(got) != 1 || got[0].DistanceMeters < 2000 {
		t.Errorf("after moving: %+v", got)
	}
}

// A report still in the stream when a driver disconnects mustn't put them
// back on the map.
func TestPositionForUnregisteredDriverIsIgnored(t *testing.T) {
	s := newStore(t)
	online(t, s, "d1", "sedan", 37.7885, -122.4080)
	if err := s.Unregister(ctx, "d1"); err != nil {
		t.Fatal(err)
	}
	if report(t, s, "d1", "sedan", 37.7885, -122.4080, time.Now()) {
		t.Error("position recorded for a driver who had disconnected")
	}
	if got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10); len(got) != 0 {
		t.Errorf("ghost driver matchable: %s", ids(got))
	}
}

func TestSweepDropsSilentDrivers(t *testing.T) {
	s := newStore(t)
	online(t, s, "quiet", "sedan", 37.7885, -122.4080)
	report(t, s, "quiet", "sedan", 37.7885, -122.4080, time.Now().Add(-time.Minute))
	online(t, s, "active", "sedan", 37.7800, -122.4100)

	swept, err := s.Sweep(ctx, time.Now().Add(-30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(swept) != "[quiet]" {
		t.Errorf("swept %v, want [quiet]", swept)
	}
	if got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10); ids(got) != "[active]" {
		t.Errorf("after sweep: %s", ids(got))
	}

	// Still registered: reporting again puts them back.
	report(t, s, "quiet", "sedan", 37.7885, -122.4080, time.Now())
	if got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10); ids(got) != "[quiet active]" {
		t.Errorf("after reporting again: %s", ids(got))
	}
}

// Many matchers, possibly in several replicas, racing for one driver: one wins.
func TestClaimIsExclusiveAndHidesTheDriver(t *testing.T) {
	s := newStore(t)
	online(t, s, "d1", "sedan", 37.7885, -122.4080)

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, _ := s.Claim(ctx, "d1"); ok {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d claims succeeded, want 1", wins.Load())
	}

	// A claimed driver keeps reporting positions but isn't offered.
	report(t, s, "d1", "sedan", 37.7886, -122.4081, time.Now())
	if got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10); len(got) != 0 {
		t.Errorf("claimed driver offered: %s", ids(got))
	}
	_ = s.Release(ctx, "d1")
	if got, _ := s.Nearest(ctx, "sedan", riderLat, riderLon, 5000, 10); ids(got) != "[d1]" {
		t.Errorf("released driver not offered: %s", ids(got))
	}
	if ok, _ := s.Claim(ctx, "nobody"); ok {
		t.Error("claimed a driver who isn't registered")
	}
}
