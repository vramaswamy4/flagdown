// Package messaging connects the services to RabbitMQ: one durable topic
// exchange for trips, durable queues, persistent messages, and acks sent only
// after a handler has finished its work.
package messaging

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/retry"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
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
	err = b.ch.PublishWithContext(ctx, b.exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	if err != nil {
		return fmt.Errorf("publish %s: %w", routingKey, err)
	}
	return nil
}

// Handler processes one message. Returning nil acknowledges it.
type Handler func(ctx context.Context, msg contracts.AmqpMessage) error

// Consume hands messages from queue to h, one at a time, until ctx is done or
// the connection drops. A message is acked only after h returns nil, so a
// service that dies mid-message has it redelivered when it comes back.
func (b *Broker) Consume(ctx context.Context, queue string, h Handler) error {
	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("open channel for %s: %w", queue, err)
	}
	defer ch.Close()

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

func handle(ctx context.Context, queue string, d amqp.Delivery, h Handler) {
	var msg contracts.AmqpMessage
	if err := json.Unmarshal(d.Body, &msg); err != nil {
		log.Printf("%s: dropping malformed message: %v", queue, err)
		_ = d.Nack(false, false) // redelivering it can't fix it
		return
	}

	if err := h(ctx, msg); err != nil {
		// Requeueing a message that always fails would loop forever. Until
		// there's a dead-letter queue to park it in, it's dropped and logged.
		log.Printf("%s: handler failed, dropping message: %v", queue, err)
		_ = d.Nack(false, false)
		return
	}

	if err := d.Ack(false); err != nil {
		log.Printf("%s: ack failed: %v", queue, err)
	}
}
