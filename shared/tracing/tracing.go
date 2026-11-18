// Package tracing sets up OpenTelemetry for a service: spans exported over
// OTLP to Jaeger, W3C trace context propagated through HTTP, gRPC and
// RabbitMQ headers, so one ride is one trace across every hop.
package tracing

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Init installs the global tracer provider and propagator. Spans go to the
// OTLP endpoint in OTEL_EXPORTER_OTLP_ENDPOINT (read by the exporter itself);
// without it, spans are still created, so context still propagates, but
// nothing is exported. The returned function flushes buffered spans; call it
// on shutdown.
func Init(ctx context.Context, service string) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})

	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		log.Printf("OTEL_EXPORTER_OTLP_ENDPOINT not set: traces aren't exported")
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithResource(serviceResource(service))))
		return func(context.Context) error { return nil }, nil
	}

	// The exporter connects lazily and retries on its own, so a collector
	// that isn't up yet doesn't stop the service starting.
	exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("create OTLP exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(time.Second)),
		sdktrace.WithResource(serviceResource(service)),
		// Every trace, in development. In production this would be a ratio,
		// decided at the root and followed downstream.
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

func serviceResource(service string) *resource.Resource {
	return resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(service))
}

func tracer() trace.Tracer { return otel.Tracer("flagdown") }

// Start begins a span named name as a child of whatever span ctx carries.
func Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return tracer().Start(ctx, name, opts...)
}

// HTTP traces each request as a server span named after the route pattern it
// matched, like "POST /trip/start". It must wrap a ServeMux, which fills in
// r.Pattern. Probes, scrapes and WebSocket connections aren't traced: a socket
// lives for minutes, and a span that long says nothing about any one ride.
func HTTP(next http.Handler) http.Handler {
	named := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
		if r.Pattern != "" {
			trace.SpanFromContext(r.Context()).SetName(r.Pattern)
		}
	})
	return otelhttp.NewHandler(named, "http",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/healthz" && r.URL.Path != "/metrics" && !strings.HasPrefix(r.URL.Path, "/ws/")
		}))
}

// Transport traces outgoing HTTP calls, such as the trip service's calls to
// OSRM, as client spans.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return otelhttp.NewTransport(base)
}

// Inject writes ctx's trace context into AMQP message headers.
func Inject(ctx context.Context, headers amqp.Table) {
	otel.GetTextMapPropagator().Inject(ctx, amqpCarrier(headers))
}

// Extract returns ctx carrying the trace context found in AMQP headers, if
// any, so spans started from it continue the publisher's trace.
func Extract(ctx context.Context, headers amqp.Table) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, amqpCarrier(headers))
}

// amqpCarrier lets the propagator read and write AMQP headers, which are a
// map of arbitrary values; trace context is always strings.
type amqpCarrier amqp.Table

func (c amqpCarrier) Get(key string) string {
	v, _ := c[key].(string)
	return v
}

func (c amqpCarrier) Set(key, value string) { c[key] = value }

func (c amqpCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}
