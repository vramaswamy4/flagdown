// Package metrics holds the Prometheus metrics every service shares (HTTP,
// gRPC and RabbitMQ traffic) and the /metrics endpoint. Metrics that belong to
// one service, like match latency, are defined in that service.
//
// Every series is per process. Prometheus adds the pod and service labels when
// it scrapes, so nothing here names the service.
package metrics

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/felixge/httpsnoop"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

var (
	httpRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "HTTP requests by route and status code.",
	}, []string{"route", "code"})
	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request duration by route. WebSocket routes are left out: their duration is the connection's lifetime.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route"})

	grpcHandled = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "grpc_server_handled_total",
		Help: "gRPC calls handled by method and status code.",
	}, []string{"method", "code"})
	grpcDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "grpc_server_handling_seconds",
		Help:    "gRPC handling time by method.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method"})

	// MessagesPublished counts messages sent to RabbitMQ, by routing key and
	// whether the publish succeeded.
	MessagesPublished = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flagdown_messages_published_total",
		Help: "Messages published to RabbitMQ by routing key and result (ok, error).",
	}, []string{"routing_key", "result"})

	// MessagesConsumed counts deliveries by how they ended: acked, dead-lettered
	// after the retries, or requeued because the service was stopping.
	MessagesConsumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flagdown_messages_consumed_total",
		Help: "Messages consumed from RabbitMQ by routing key and outcome (acked, dead_lettered, requeued, malformed).",
	}, []string{"routing_key", "outcome"})

	// MessageHandling is the time from receiving a delivery to acking or
	// rejecting it, retries included.
	MessageHandling = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "flagdown_message_handling_seconds",
		Help:    "Time to handle a RabbitMQ delivery, retries included, by routing key.",
		Buckets: prometheus.DefBuckets,
	}, []string{"routing_key"})
)

// Handler serves the process's metrics in Prometheus's text format.
func Handler() http.Handler { return promhttp.Handler() }

// Serve exposes /metrics on addr, for services whose main listener is gRPC.
// It runs until the process exits; a failure is logged, not fatal, because
// the service can still do its job without being measured.
func Serve(addr string) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", Handler())
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Printf("metrics server on %s: %v", addr, err)
		}
	}()
}

// HTTP records each request against the route pattern it matched, like
// "POST /trip/start", rather than the raw path, so IDs in paths can't create a
// series per request. It must wrap a ServeMux: the mux fills in r.Pattern.
// Probes and scrapes aren't recorded.
func HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// httpsnoop keeps the writer's optional interfaces, which a plain
		// wrapper would hide; the WebSocket upgrade needs http.Hijacker.
		m := httpsnoop.CaptureMetrics(next, w, r)

		route := r.Pattern
		switch {
		case route == "GET /healthz" || route == "GET /metrics":
			return
		case route == "":
			route = "unmatched"
		}
		httpRequests.WithLabelValues(route, statusText(m.Code)).Inc()
		if !strings.HasPrefix(route, "GET /ws/") {
			httpDuration.WithLabelValues(route).Observe(m.Duration.Seconds())
		}
	})
}

func statusText(code int) string {
	if code == 0 {
		code = http.StatusOK
	}
	return strconv.Itoa(code)
}

// UnaryServerInterceptor records every unary gRPC call's method, status code
// and duration. Health checks are left out: they're the kubelet, not traffic.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		if strings.HasPrefix(info.FullMethod, "/grpc.health.") {
			return resp, err
		}
		grpcHandled.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
		grpcDuration.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
		return resp, err
	}
}
