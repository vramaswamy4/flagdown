// Package messaging connects the services to RabbitMQ: one durable topic
// exchange for trips, durable queues, persistent messages, and acks sent only
// after a handler has finished its work.
package messaging

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/metrics"
	"flagdown/shared/retry"
	"flagdown/shared/tracing"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// connectRetry covers a broker that is still starting: about three minutes.
var connectRetry = retry.Config{MaxRetries: 20, InitialWait: time.Second, MaxWait: 10 * time.Second}

type Broker struct {
	conn     *amqp.Connection
	ch       *amqp.Channel // publishing; each consumer opens its own channel
	exchange string
}

// Connect dials RabbitMQ and declares the topology. It retries with backoff,
// so a service can start before the broker is ready.
func Connect(ctx context.Context, uri string) (*Broker, error) {
	return connect(ctx, uri, TripExchange, declareTopology)
}

// connect lets tests use their own exchange, so test messages can never reach
// the queues a running service consumes.
func connect(ctx context.Context, uri, exchange string, declare func(*amqp.Channel) error) (*Broker, error) {
	var conn *amqp.Connection
	err := retry.WithBackoff(ctx, connectRetry, func() error {
		c, err := amqp.Dial(uri)
		if err != nil {
			return err
		}
		conn = c
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}
	if err := declare(ch); err != nil {
		conn.Close()
		return nil, err
	}
	return &Broker{conn: conn, ch: ch, exchange: exchange}, nil
}

// Close closes the connection and every channel on it.
func (b *Broker) Close() error {
	return b.conn.Close()
}

// Closed fires when the connection drops. The client library doesn't
// reconnect, so services exit on it and let Kubernetes restart them; Connect
// then retries until the broker is back.
func (b *Broker) Closed() <-chan *amqp.Error {
	return b.conn.NotifyClose(make(chan *amqp.Error, 1))
}

// Publish sends msg to the trip exchange. Messages are persistent, so they
// survive a broker restart once they're in a durable queue.
func (b *Broker) Publish(ctx context.Context, routingKey string, msg contracts.AmqpMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode %s: %w", routingKey, err)
	}

	ctx, span := tracing.Start(ctx, "publish "+routingKey, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", b.exchange),
			attribute.String("messaging.rabbitmq.destination.routing_key", routingKey)))
	defer span.End()

	// AMQP's own timestamp property has one-second resolution, too coarse for
	// latencies measured in milliseconds.
	headers := amqp.Table{publishedAtHeader: time.Now().UnixMicro()}
	// The trace context rides in the headers, so the consumer's span joins this
	// trace instead of starting its own.
	tracing.Inject(ctx, headers)

	err = b.ch.PublishWithContext(ctx, b.exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Headers:      headers,
		Body:         body,
	})
	if err != nil {
		metrics.MessagesPublished.WithLabelValues(routingKey, "error").Inc()
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("publish %s: %w", routingKey, err)
	}
	metrics.MessagesPublished.WithLabelValues(routingKey, "ok").Inc()
	return nil
}

const publishedAtHeader = "x-published-at-us"

// Message is one delivery: the envelope plus the routing key it arrived with,
// so a handler bound to several keys can tell them apart.
type Message struct {
	RoutingKey string
	// PublishedAt is when the publisher sent it, by the publisher's clock; zero
	// if it didn't say.
	PublishedAt time.Time
	contracts.AmqpMessage
}

// Handler processes one message. Returning nil acknowledges it.
type Handler func(ctx context.Context, msg Message) error

// Consume hands messages from a shared work queue to h, one at a time, until
// ctx is done or the connection drops. Replicas consuming the same queue split
// the messages between them. A message is acked only after h returns nil, so a
// service that dies mid-message has it redelivered when it comes back.
func (b *Broker) Consume(ctx context.Context, queue string, h Handler) error {
	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel for %s: %w", queue, err)
	}
	defer ch.Close()
	return consume(ctx, ch, queue, h)
}

// Subscribe gives this process its own copy of every message with one of the
// routing keys, through a private queue that disappears with the connection.
// It suits the gateway: each replica holds different WebSockets, so each needs
// every notification, and keeps the ones whose owner is connected to it. A
// shared queue would hand each message to one replica, which might not be it.
func (b *Broker) Subscribe(ctx context.Context, keys []string, h Handler) error {
	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel: %w", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare("", false, true, true, false, nil) // server-named, exclusive, auto-delete
	if err != nil {
		return fmt.Errorf("declare subscription queue: %w", err)
	}
	for _, key := range keys {
		if err := ch.QueueBind(q.Name, key, b.exchange, false, nil); err != nil {
			return fmt.Errorf("bind subscription to %s: %w", key, err)
		}
	}
	return consume(ctx, ch, q.Name, h)
}

func consume(ctx context.Context, ch *amqp.Channel, queue string, h Handler) error {
	// Prefetch 1: the broker sends this consumer its next message only after it
	// acks the current one, so work isn't queued behind a slow replica while
	// another sits idle.
	if err := ch.Qos(1, 0, false); err != nil {
		return fmt.Errorf("set prefetch on %s: %w", queue, err)
	}

	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume %s: %w", queue, err)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("consume %s: channel closed", queue)
			}
			handle(ctx, queue, d, h)
		}
	}
}

// handlerRetry covers a dependency blinking (a database failover, a broker
// hiccup): a few attempts over a few seconds. Anything that fails longer is
// dead-lettered for a person to look at.
var handlerRetry = retry.Config{MaxRetries: 3, InitialWait: 250 * time.Millisecond, MaxWait: 2 * time.Second}

func handle(ctx context.Context, queue string, d amqp.Delivery, h Handler) {
	start := time.Now()
	var msg Message
	if err := json.Unmarshal(d.Body, &msg.AmqpMessage); err != nil {
		log.Printf("%s: malformed message, dead-lettering: %v", queue, err)
		_ = d.Nack(false, false) // retrying can't fix it
		metrics.MessagesConsumed.WithLabelValues(d.RoutingKey, "malformed").Inc()
		return
	}
	msg.RoutingKey = d.RoutingKey
	if us, ok := d.Headers[publishedAtHeader].(int64); ok {
		msg.PublishedAt = time.UnixMicro(us)
	}

	// The shutdown checks below use the consumer's ctx; only the handler gets
	// the one carrying the trace.
	spanCtx, span := tracing.Start(tracing.Extract(ctx, d.Headers), "process "+msg.RoutingKey,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.rabbitmq.destination.routing_key", msg.RoutingKey),
			attribute.String("messaging.destination.name", queue),
			attribute.String("flagdown.owner_id", msg.OwnerID)))
	defer span.End()

	attempts := 0
	err := retry.WithBackoff(ctx, handlerRetry, func() error {
		attempts++
		return h(spanCtx, msg)
	})
	span.SetAttributes(attribute.Int("flagdown.attempts", attempts))
	outcome := "acked"
	switch {
	case err == nil:
		if err := d.Ack(false); err != nil {
			log.Printf("%s: ack failed: %v", queue, err)
		}
	case ctx.Err() != nil:
		// Shutting down mid-retry: put it back for the next consumer rather than
		// dead-letter a message that may well be fine.
		_ = d.Nack(false, true)
		outcome = "requeued"
	default:
		log.Printf("%s: %s failed after retries, dead-lettering: %v", queue, msg.RoutingKey, err)
		_ = d.Nack(false, false)
		outcome = "dead_lettered"
	}
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	span.SetAttributes(attribute.String("flagdown.outcome", outcome))
	metrics.MessagesConsumed.WithLabelValues(msg.RoutingKey, outcome).Inc()
	metrics.MessageHandling.WithLabelValues(msg.RoutingKey).Observe(time.Since(start).Seconds())
}
