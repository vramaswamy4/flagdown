package service

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"flagdown/shared/types"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

var (
	sjPickup      = &types.Coordinate{Latitude: 37.269980, Longitude: -121.906780}
	sjDestination = &types.Coordinate{Latitude: 37.317907, Longitude: -121.919573}
)

// osrmStub serves a canned OSRM response and counts the requests it gets.
func osrmStub(t *testing.T, timeout time.Duration, handler http.HandlerFunc) (*service, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	return &service{osrm: osrmClient{baseURL: srv.URL, timeout: timeout, http: srv.Client()}}, &hits
}

func reply(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

func TestGetRouteResponses(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		wantErr error // nil means a route comes back
	}{
		{"ok", 200, `{"code":"Ok","routes":[{"distance":6714.2,"duration":596.9,"geometry":{"coordinates":[[-121.9,37.27],[-121.92,37.32]]}}],"waypoints":[{"distance":5.0},{"distance":43.6}]}`, nil},
		{"no route", 200, `{"code":"NoRoute","message":"Impossible route between points","routes":[]}`, domain.ErrRouteNotFound},
		{"ok with no routes", 200, `{"code":"Ok","routes":[]}`, domain.ErrRouteNotFound},
		// What the real OSRM returns for two pins in the Pacific: both snapped to
		// the same Hawaiian road, hundreds of km away.
		{"points far from any road", 200, `{"code":"Ok","routes":[{"distance":0,"duration":0}],"waypoints":[{"distance":507000},{"distance":430000}]}`, domain.ErrRouteNotFound},
		{"pickup snapped 2 km", 200, `{"code":"Ok","routes":[{"distance":900,"duration":120}],"waypoints":[{"distance":2000},{"distance":10}]}`, domain.ErrRouteNotFound},
		{"zero-length route", 200, `{"code":"Ok","routes":[{"distance":0,"duration":0}],"waypoints":[{"distance":3},{"distance":3}]}`, domain.ErrRouteNotFound},
		{"invalid value on a 400", 400, `{"code":"InvalidValue","message":"Invalid coordinate value."}`, domain.ErrInvalidCoordinates},
		{"gateway error with an HTML body", 502, `<html>Bad Gateway</html>`, domain.ErrRoutingUnavailable},
		{"unknown code", 200, `{"code":"TooBig","message":"Too many trace coordinates"}`, domain.ErrRoutingUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, _ := osrmStub(t, time.Second, reply(tt.status, tt.body))

			route, err := svc.GetRoute(context.Background(), sjPickup, sjDestination)

			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(route.Routes) != 1 || route.Routes[0].Distance != 6714.2 {
					t.Fatalf("got %+v, want the one stubbed route", route)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestGetRouteSendsLongitudeFirst(t *testing.T) {
	var gotPath, gotGeometries string
	svc, _ := osrmStub(t, time.Second, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotGeometries = r.URL.Path, r.URL.Query().Get("geometries")
		reply(200, `{"code":"Ok","routes":[{"distance":1,"duration":1}]}`)(w, r)
	})

	if _, err := svc.GetRoute(context.Background(), sjPickup, sjDestination); err != nil {
		t.Fatal(err)
	}
	want := "/route/v1/driving/-121.906780,37.269980;-121.919573,37.317907"
	if gotPath != want {
		t.Errorf("path = %q, want %q", gotPath, want)
	}
	if gotGeometries != "geojson" {
		t.Errorf("geometries = %q, want geojson", gotGeometries)
	}
}

func TestGetRouteRejectsBadCoordinatesWithoutCallingOSRM(t *testing.T) {
	svc, hits := osrmStub(t, time.Second, reply(200, `{"code":"Ok"}`))

	bad := []*types.Coordinate{
		nil,
		{Latitude: -121.9, Longitude: 37.3}, // swapped: latitude out of range
		{Latitude: 37.3, Longitude: 200},
	}
	for _, c := range bad {
		if _, err := svc.GetRoute(context.Background(), c, sjDestination); !errors.Is(err, domain.ErrInvalidCoordinates) {
			t.Errorf("pickup %+v: got %v, want ErrInvalidCoordinates", c, err)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("OSRM was called %d times, want 0", n)
	}
}

func TestGetRouteTimesOut(t *testing.T) {
	svc, _ := osrmStub(t, 50*time.Millisecond, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})

	start := time.Now()
	_, err := svc.GetRoute(context.Background(), sjPickup, sjDestination)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("took %v; the timeout didn't cut the request short", elapsed)
	}
}

func TestGetRouteStopsWhenCallerGivesUp(t *testing.T) {
	svc, _ := osrmStub(t, time.Second, reply(200, `{"code":"Ok"}`))

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the rider closed the tab before we got here

	if _, err := svc.GetRoute(ctx, sjPickup, sjDestination); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestGetRouteWhenOSRMIsDown(t *testing.T) {
	srv := httptest.NewServer(reply(200, ""))
	srv.Close() // nothing listening any more
	svc := &service{osrm: osrmClient{baseURL: srv.URL, timeout: time.Second, http: &http.Client{}}}

	if _, err := svc.GetRoute(context.Background(), sjPickup, sjDestination); !errors.Is(err, domain.ErrRoutingUnavailable) {
		t.Fatalf("got %v, want ErrRoutingUnavailable", err)
	}
}
