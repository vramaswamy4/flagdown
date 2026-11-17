package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// These tests need a real broker. CI runs one as a service container; locally,
// `tilt up` port-forwards the cluster's:
//
//	RABBITMQ_URI=amqp://flagdown:flagdown@localhost:5672/ go test ./shared/messaging/
func brokerURI(t *testing.T) string {
	t.Helper()
	uri := os.Getenv("RABBITMQ_URI")
	if uri == "" {
		t.Skip("RABBITMQ_URI not set")
	}
	return uri
}

// testExchange is separate from the real "trip" exchange, so nothing a test
// publishes reaches a queue that a running service consumes.
const testExchange = "flagdown.test"

// connectForTest connects with the test exchange and none of the real queues.
func connectForTest(t *testing.T) *Broker {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b, err := connect(ctx, brokerURI(t), testExchange, func(ch *amqp.Channel) error {
		return ch.ExchangeDeclare(testExchange, amqp.ExchangeTopic, false, true, false, false, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

// privateQueue declares a server-named queue bound to key, deleted when the
// test disconnects. It gets its own copy of every matching message, so a
// running service consuming the real queues can't take them first.
func privateQueue(t *testing.T, b *Broker, key string) string {
	t.Helper()
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ch.Close() })
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q.Name, key, b.exchange, false, nil); err != nil {
		t.Fatal(err)
	}
	return q.Name
}

// consumeInto runs Consume in the background and forwards each message to a
// channel, returning the handler's result from the results function.
func consumeInto(t *testing.T, b *Broker, queue string, result func(Message) error) <-chan Message {
	t.Helper()
	got := make(chan Message, 10)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go b.Consume(ctx, queue, func(ctx context.Context, msg Message) error {
		got <- msg
		return result(msg)
	})
	return got
}

func next(t *testing.T, ch <-chan Message) Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no message within 5s")
		return Message{}
	}
}

func TestPublishAndConsume(t *testing.T) {
	b := connectForTest(t)
	queue := privateQueue(t, b, contracts.TripEventCreated)
	got := consumeInto(t, b, queue, func(Message) error { return nil })

	data := json.RawMessage(`{"trip":{"id":"t1","userID":"rider-1"}}`)
	if err := b.Publish(context.Background(), contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "rider-1", Data: data}); err != nil {
		t.Fatal(err)
	}

	msg := next(t, got)
	if msg.OwnerID != "rider-1" || string(msg.Data) != string(data) || msg.RoutingKey != contracts.TripEventCreated {
		t.Errorf("got %+v", msg)
	}
}

// A handler that fails must not get the same message again and again; the
// consumer has to keep going with the next one.
func TestFailedMessageIsNotRedeliveredForever(t *testing.T) {
	b := connectForTest(t)
	queue := privateQueue(t, b, contracts.TripEventCreated)
	got := consumeInto(t, b, queue, func(msg Message) error {
		if msg.OwnerID == "poison" {
			return errors.New("always fails")
		}
		return nil
	})

	ctx := context.Background()
	_ = b.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "poison", Data: json.RawMessage(`{}`)})
	_ = b.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "fine", Data: json.RawMessage(`{}`)})

	if first := next(t, got); first.OwnerID != "poison" {
		t.Fatalf("first message = %q", first.OwnerID)
	}
	if second := next(t, got); second.OwnerID != "fine" {
		t.Errorf("second message = %q, want the next one rather than a redelivery", second.OwnerID)
	}
}

func TestMalformedMessageIsSkipped(t *testing.T) {
	b := connectForTest(t)
	queue := privateQueue(t, b, contracts.TripEventCreated)
	got := consumeInto(t, b, queue, func(Message) error { return nil })

	ctx := context.Background()
	err := b.ch.PublishWithContext(ctx, b.exchange, contracts.TripEventCreated, false, false, amqp.Publishing{Body: []byte("not json")})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "after", Data: json.RawMessage(`{}`)})

	if msg := next(t, got); msg.OwnerID != "after" {
		t.Errorf("got %+v, want the valid message after the malformed one", msg)
	}
}

// Each gateway replica holds different sockets, so every subscriber must get
// its own copy of each message, with the routing key it was published under.
func TestSubscribeGivesEverySubscriberACopy(t *testing.T) {
	b := connectForTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	keys := []string{contracts.TripEventDriverAssigned, contracts.DriverCmdTripRequest}
	replicas := make([]chan Message, 2)
	for i := range replicas {
		replicas[i] = make(chan Message, 10)
		got := replicas[i]
		go b.Subscribe(ctx, keys, func(ctx context.Context, msg Message) error {
			got <- msg
			return nil
		})
	}
	time.Sleep(300 * time.Millisecond) // let both subscriptions bind before publishing

	_ = b.Publish(ctx, contracts.DriverCmdTripRequest, contracts.AmqpMessage{OwnerID: "driver-1", Data: json.RawMessage(`{}`)})
	_ = b.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "not-subscribed", Data: json.RawMessage(`{}`)})
	_ = b.Publish(ctx, contracts.TripEventDriverAssigned, contracts.AmqpMessage{OwnerID: "rider-1", Data: json.RawMessage(`{}`)})

	for i, got := range replicas {
		first, second := next(t, got), next(t, got)
		if first.RoutingKey != contracts.DriverCmdTripRequest || first.OwnerID != "driver-1" ||
			second.RoutingKey != contracts.TripEventDriverAssigned || second.OwnerID != "rider-1" {
			t.Errorf("replica %d got %+v then %+v", i, first, second)
		}
	}
}

// Uses the real Connect, which declares the real topology; it publishes nothing.
func TestTopologyIsDeclaredOnConnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b, err := Connect(ctx, brokerURI(t))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()

	for queue := range workQueues {
		// A passive declare fails if the queue doesn't exist, without creating it.
		if _, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil); err != nil {
			t.Errorf("queue %s: %v", queue, err)
		}
	}
}

// Connect keeps retrying while the broker is unreachable, but gives up when
// its context does. This one needs no broker.
func TestConnectGivesUpWithItsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := Connect(ctx, "amqp://flagdown:flagdown@127.0.0.1:1/")
	if err == nil {
		t.Fatal("connected to a port nothing listens on")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want it to end with the context's deadline", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %v; it should stop when the context does", time.Since(start))
	}
}
