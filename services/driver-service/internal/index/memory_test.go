package index

import (
	"context"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"fmt"
	"sync"
	"testing"
)

var (
	ctx = context.Background()
	// Points in San Francisco, roughly 1 km apart going south from Market St.
	market   = domain.Location{Latitude: 37.7890, Longitude: -122.4010}
	soma     = domain.Location{Latitude: 37.7800, Longitude: -122.4010}
	mission  = domain.Location{Latitude: 37.7600, Longitude: -122.4150}
	oakland  = domain.Location{Latitude: 37.8044, Longitude: -122.2712} // ~12 km away
	riderLoc = domain.Location{Latitude: 37.7895, Longitude: -122.4010}
)

func online(t *testing.T, m *Memory, id, pkg string, loc *domain.Location) {
	t.Helper()
	if err := m.Register(ctx, &domain.Driver{ID: id, PackageSlug: pkg}); err != nil {
		t.Fatal(err)
	}
	if loc != nil {
		if _, err := m.UpdateLocation(ctx, id, *loc); err != nil {
			t.Fatal(err)
		}
	}
}

func ids(drivers []*domain.Driver) []string {
	out := make([]string, len(drivers))
	for i, d := range drivers {
		out[i] = d.ID
	}
	return out
}

func TestNearestOrdersByDistanceAndFiltersPackage(t *testing.T) {
	m := NewMemory()
	online(t, m, "far", "sedan", &mission)
	online(t, m, "near", "sedan", &market)
	online(t, m, "middle", "sedan", &soma)
	online(t, m, "suv-next-door", "suv", &market)
	online(t, m, "no-location-yet", "sedan", nil)

	got, err := m.Nearest(ctx, "sedan", riderLoc, 5000, 10)
	if err != nil {
		t.Fatal(err)
	}
	if want := "[near middle far]"; fmt.Sprint(ids(got)) != want {
		t.Errorf("got %v, want %s", ids(got), want)
	}
}

func TestNearestRespectsRadiusAndLimit(t *testing.T) {
	m := NewMemory()
	online(t, m, "near", "sedan", &market)
	online(t, m, "middle", "sedan", &soma)
	online(t, m, "oakland", "sedan", &oakland)

	within5km, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 10)
	if fmt.Sprint(ids(within5km)) != "[near middle]" {
		t.Errorf("5 km radius: got %v, want [near middle]", ids(within5km))
	}

	closestOne, _ := m.Nearest(ctx, "sedan", riderLoc, 50000, 1)
	if fmt.Sprint(ids(closestOne)) != "[near]" {
		t.Errorf("limit 1: got %v, want [near]", ids(closestOne))
	}
}

func TestUnregisterAndReregister(t *testing.T) {
	m := NewMemory()
	online(t, m, "d1", "sedan", &market)

	if err := m.Unregister(ctx, "d1"); err != nil {
		t.Fatal(err)
	}
	if err := m.Unregister(ctx, "d1"); err != nil {
		t.Errorf("second unregister: %v, want nil (removing an absent driver is fine)", err)
	}
	if got, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 10); len(got) != 0 {
		t.Errorf("unregistered driver still matchable: %v", ids(got))
	}

	// A reconnect re-registers under the same ID, possibly for another package.
	online(t, m, "d1", "sedan", &market)
	online(t, m, "d1", "luxury", nil)
	if got, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 10); len(got) != 0 {
		t.Errorf("re-registered driver still listed under the old package: %v", ids(got))
	}
}

func TestUpdateLocationForUnknownDriver(t *testing.T) {
	if _, err := NewMemory().UpdateLocation(ctx, "ghost", market); !errors.Is(err, domain.ErrDriverNotFound) {
		t.Fatalf("got %v, want ErrDriverNotFound", err)
	}
}

// The index hands out copies; changing one must not change the index.
func TestReturnedDriversAreCopies(t *testing.T) {
	m := NewMemory()
	online(t, m, "d1", "sedan", &market)

	got, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 1)
	got[0].Location.Latitude = 0
	got[0].PackageSlug = "luxury"

	again, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 1)
	if len(again) != 1 || again[0].Location.Latitude != market.Latitude {
		t.Fatalf("index was modified through a returned driver: %+v", again)
	}
}

// Registrations, position reports and matching all arrive concurrently.
// Run with -race.
func TestConcurrentUse(t *testing.T) {
	m := NewMemory()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("d%d", i)
			_ = m.Register(ctx, &domain.Driver{ID: id, PackageSlug: "sedan"})
			_, _ = m.UpdateLocation(ctx, id, market)
			_, _ = m.Nearest(ctx, "sedan", riderLoc, 5000, 5)
			if i%2 == 0 {
				_ = m.Unregister(ctx, id)
			}
		}(i)
	}
	wg.Wait()

	if got, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 0); len(got) != 25 {
		t.Errorf("got %d drivers online, want 25", len(got))
	}
}

func TestClaimIsExclusive(t *testing.T) {
	m := NewMemory()
	online(t, m, "d1", "sedan", &market)

	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, _ := m.Claim(ctx, "d1"); ok {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("%d goroutines claimed the same driver, want 1", wins)
	}

	if got, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 10); len(got) != 0 {
		t.Errorf("claimed driver still offered: %v", ids(got))
	}
	_ = m.Release(ctx, "d1")
	if got, _ := m.Nearest(ctx, "sedan", riderLoc, 5000, 10); len(got) != 1 {
		t.Errorf("released driver not available again")
	}
	if ok, _ := m.Claim(ctx, "ghost"); ok {
		t.Error("claimed a driver who isn't online")
	}
}
