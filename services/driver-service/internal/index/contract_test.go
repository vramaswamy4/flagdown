package index

import (
	"context"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/shared/contracts"
	"flagdown/shared/geo"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// placeFunc puts a registered driver at a location, the way positions reach
// that implementation.
type placeFunc func(t *testing.T, id, pkg string, loc domain.Location)

func TestMemoryContract(t *testing.T) {
	runIndexContract(t, func(t *testing.T) (domain.DriverIndex, placeFunc) {
		m := NewMemory()
		return m, func(t *testing.T, id, pkg string, loc domain.Location) {
			if _, err := m.UpdateLocation(ctx, id, loc); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// Needs a Redis; uses database 13 so it never touches the dev index.
func TestRedisContract(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set")
	}
	runIndexContract(t, func(t *testing.T) (domain.DriverIndex, placeFunc) {
		rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
		rdb.FlushDB(context.Background())
		t.Cleanup(func() { rdb.FlushDB(context.Background()); rdb.Close() })
		store := geo.NewStore(rdb)
		return NewRedis(store), func(t *testing.T, id, pkg string, loc domain.Location) {
			ok, err := store.RecordPosition(ctx, contracts.DriverPosition{DriverID: id, PackageSlug: pkg, Latitude: loc.Latitude, Longitude: loc.Longitude, At: time.Now()})
			if err != nil || !ok {
				t.Fatalf("record position for %s: %v, %v", id, ok, err)
			}
		}
	})
}

func runIndexContract(t *testing.T, newIndex func(*testing.T) (domain.DriverIndex, placeFunc)) {
	join := func(t *testing.T, idx domain.DriverIndex, place placeFunc, id, pkg string, loc *domain.Location) {
		t.Helper()
		if err := idx.Register(ctx, &domain.Driver{ID: id, Name: "Driver " + id, CarPlate: "7ABC123", PackageSlug: pkg}); err != nil {
			t.Fatal(err)
		}
		if loc != nil {
			place(t, id, pkg, *loc)
		}
	}
	nearest := func(t *testing.T, idx domain.DriverIndex, limit int) string {
		t.Helper()
		got, err := idx.Nearest(ctx, "sedan", riderLoc, 5000, limit)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(ids(got))
	}

	t.Run("nearest of the package, closest first, with identity", func(t *testing.T) {
		idx, place := newIndex(t)
		join(t, idx, place, "far", "sedan", &mission)
		join(t, idx, place, "near", "sedan", &market)
		join(t, idx, place, "middle", "sedan", &soma)
		join(t, idx, place, "suv", "suv", &market)
		join(t, idx, place, "oakland", "sedan", &oakland)
		join(t, idx, place, "no-position", "sedan", nil)

		if got := nearest(t, idx, 10); got != "[near middle far]" {
			t.Errorf("got %s, want [near middle far]", got)
		}
		if got := nearest(t, idx, 1); got != "[near]" {
			t.Errorf("limit 1: got %s", got)
		}
		d, _ := idx.Nearest(ctx, "sedan", riderLoc, 5000, 1)
		if d[0].Name != "Driver near" || d[0].CarPlate != "7ABC123" || d[0].Location == nil {
			t.Errorf("nearest driver = %+v, want identity and location", d[0])
		}
	})

	t.Run("unregistered drivers aren't offered", func(t *testing.T) {
		idx, place := newIndex(t)
		join(t, idx, place, "d1", "sedan", &market)
		_ = idx.Unregister(ctx, "d1")
		if err := idx.Unregister(ctx, "d1"); err != nil {
			t.Errorf("second unregister: %v", err)
		}
		if got := nearest(t, idx, 10); got != "[]" {
			t.Errorf("got %s after unregistering", got)
		}
	})

	t.Run("claims are exclusive, hide the driver, and end on release or reconnect", func(t *testing.T) {
		idx, place := newIndex(t)
		join(t, idx, place, "d1", "sedan", &market)

		var wins atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if ok, _ := idx.Claim(ctx, "d1"); ok {
					wins.Add(1)
				}
			}()
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%d claims won, want 1", wins.Load())
		}
		if got := nearest(t, idx, 10); got != "[]" {
			t.Errorf("claimed driver offered: %s", got)
		}

		_ = idx.Release(ctx, "d1")
		if got := nearest(t, idx, 10); got != "[d1]" {
			t.Errorf("after release: %s", got)
		}

		_, _ = idx.Claim(ctx, "d1")
		join(t, idx, place, "d1", "sedan", &market) // reconnects
		if got := nearest(t, idx, 10); got != "[d1]" {
			t.Errorf("after reconnecting: %s, want available again", got)
		}
		if ok, _ := idx.Claim(ctx, "ghost"); ok {
			t.Error("claimed a driver who isn't registered")
		}
	})
}
