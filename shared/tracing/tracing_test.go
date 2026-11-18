package tracing

import (
	"context"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestTraceContextRoundTripsThroughAMQPHeaders(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	ctx, span := sdktrace.NewTracerProvider().Tracer("test").Start(context.Background(), "publish")
	defer span.End()

	headers := amqp.Table{"x-published-at-us": int64(1)} // other headers survive
	Inject(ctx, headers)
	if _, ok := headers["traceparent"].(string); !ok {
		t.Fatalf("no traceparent header: %v", headers)
	}

	got := trace.SpanContextFromContext(Extract(context.Background(), headers))
	if got.TraceID() != span.SpanContext().TraceID() || got.SpanID() != span.SpanContext().SpanID() || !got.IsRemote() {
		t.Errorf("extracted %v, want the publisher's span %v", got, span.SpanContext())
	}
	if headers["x-published-at-us"] != int64(1) {
		t.Error("injecting clobbered another header")
	}
}

func TestNoHeadersMeansNoParent(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if sc := trace.SpanContextFromContext(Extract(context.Background(), nil)); sc.IsValid() {
		t.Errorf("got a parent from nothing: %v", sc)
	}
}
