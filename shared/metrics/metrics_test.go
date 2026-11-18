package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func server(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /trips/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "missing" {
			http.NotFound(w, r)
		}
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("GET /ws/test", func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		conn.Close()
	})
	srv := httptest.NewServer(HTTP(mux))
	t.Cleanup(srv.Close)
	return srv
}

func TestHTTPRecordsTheRoutePatternNotThePath(t *testing.T) {
	srv := server(t)
	for _, path := range []string{"/trips/a", "/trips/b", "/trips/missing", "/healthz", "/nope"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}

	for _, c := range []struct {
		route, code string
		want        float64
	}{
		{"GET /trips/{id}", "200", 2},
		{"GET /trips/{id}", "404", 1},
		{"unmatched", "404", 1},
		{"GET /healthz", "200", 0},
	} {
		if got := testutil.ToFloat64(httpRequests.WithLabelValues(c.route, c.code)); got != c.want {
			t.Errorf("%s %s: %v requests, want %v", c.route, c.code, got, c.want)
		}
	}
}

// The upgrade needs the response writer's Hijack method, which a naive
// status-capturing wrapper would hide.
func TestWebSocketsStillUpgradeThroughTheMiddleware(t *testing.T) {
	srv := server(t)
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/test", nil)
	if err != nil {
		t.Fatalf("upgrade through the middleware: %v", err)
	}
	conn.Close()
}

func TestGRPCInterceptorRecordsMethodAndCode(t *testing.T) {
	intercept := UnaryServerInterceptor()
	call := func(method string, err error) {
		_, _ = intercept(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method},
			func(context.Context, any) (any, error) { return nil, err })
	}
	call("/trip.TripService/CreateTrip", nil)
	call("/trip.TripService/CreateTrip", status.Error(codes.NotFound, "no fare"))
	call("/grpc.health.v1.Health/Check", nil)

	if got := testutil.ToFloat64(grpcHandled.WithLabelValues("/trip.TripService/CreateTrip", "NotFound")); got != 1 {
		t.Errorf("NotFound calls = %v, want 1", got)
	}
	if got := testutil.ToFloat64(grpcHandled.WithLabelValues("/grpc.health.v1.Health/Check", "OK")); got != 0 {
		t.Errorf("health checks recorded: %v", got)
	}
}
