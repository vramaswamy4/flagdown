package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"fmt"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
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
	sent := time.Now()
	if err := b.Publish(context.Background(), contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "rider-1", Data: data}); err != nil {
		t.Fatal(err)
	}

	msg := next(t, got)
	if msg.OwnerID != "rider-1" || string(msg.Data) != string(data) || msg.RoutingKey != contracts.TripEventCreated {
		t.Errorf("got %+v", msg)
	}
	// The publish time survives the broker's header encoding, to the microsecond.
	if d := msg.PublishedAt.Sub(sent); d < 0 || d > time.Second {
		t.Errorf("PublishedAt = %v, sent at %v", msg.PublishedAt, sent)
	}
}

// A message whose handler keeps failing is retried a few times, then moved to
// the dead-letter queue: never dropped, and never retried forever.
func TestFailingMessageIsDeadLettered(t *testing.T) {
	b := connectForTest(t)
	queue, deadLetters := deadLetteredQueue(t, b, contracts.TripEventCreated)

	var attempts int
	got := consumeInto(t, b, queue, func(msg Message) error {
		if msg.OwnerID == "poison" {
			attempts++
			return errors.New("always fails")
		}
		return nil
	})

	ctx := context.Background()
	_ = b.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "poison", Data: json.RawMessage(`{}`)})
	_ = b.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "fine", Data: json.RawMessage(`{}`)})

	// Four attempts at the poison message (one plus three retries), then the
	// next message.
	for i := 0; i < 4; i++ {
		if m := next(t, got); m.OwnerID != "poison" {
			t.Fatalf("attempt %d got %q", i+1, m.OwnerID)
		}
	}
	if m := next(t, got); m.OwnerID != "fine" {
		t.Fatalf("after the retries got %q, want the next message", m.OwnerID)
	}

	parked := waitForMessage(t, b, deadLetters)
	var env contracts.AmqpMessage
	_ = json.Unmarshal(parked.Body, &env)
	if env.OwnerID != "poison" {
		t.Errorf("dead-lettered %q, want the poison message", env.OwnerID)
	}
}

// A handler that fails briefly (a database failover, say) succeeds on retry,
// and nothing is dead-lettered.
func TestTransientFailureIsRetried(t *testing.T) {
	b := connectForTest(t)
	queue, deadLetters := deadLetteredQueue(t, b, contracts.TripEventCreated)

	calls := 0
	got := consumeInto(t, b, queue, func(Message) error {
		calls++
		if calls < 3 {
			return errors.New("database unavailable")
		}
		return nil
	})
	_ = b.Publish(context.Background(), contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "rider-1", Data: json.RawMessage(`{}`)})

	for i := 0; i < 3; i++ {
		next(t, got)
	}
	time.Sleep(300 * time.Millisecond)
	if n := queueDepth(t, b, deadLetters); n != 0 {
		t.Errorf("%d messages dead-lettered after a successful retry", n)
	}
}

// deadLetteredQueue declares a work queue on the test exchange with its own
// dead-letter exchange and queue, all removed after the test.
func deadLetteredQueue(t *testing.T, b *Broker, key string) (queue, deadLetters string) {
	t.Helper()
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	queue, deadLetters = "flagdown.test.work."+suffix, "flagdown.test.dead."+suffix
	dlx := "flagdown.test.dlx." + suffix

	if err := declareDeadLetters(ch, dlx, deadLetters); err != nil {
		t.Fatal(err)
	}
	if err := declareWorkQueue(ch, queue, b.exchange, dlx, []string{key}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = ch.QueueDelete(queue, false, false, false)
		_, _ = ch.QueueDelete(deadLetters, false, false, false)
		_ = ch.ExchangeDelete(dlx, false, false)
		ch.Close()
	})
	return queue, deadLetters
}

func queueDepth(t *testing.T, b *Broker, queue string) int {
	t.Helper()
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, amqp.Table{})
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

func waitForMessage(t *testing.T, b *Broker, queue string) amqp.Delivery {
	t.Helper()
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if d, ok, err := ch.Get(queue, true); err == nil && ok {
			return d
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("nothing arrived in %s", queue)
	return amqp.Delivery{}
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

// The property the system's crash safety rests on: a consumer that dies
// holding a message it hasn't acked loses nothing. The broker hands the
// message to the next consumer, marked as redelivered.
func TestUnackedMessageIsRedeliveredWhenTheConsumerDies(t *testing.T) {
	first := connectForTest(t)
	queue := privateQueueShared(t, first, contracts.DriverCmdTripAccept)

	// A consumer that receives the message and dies before acking it.
	ch, err := first.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	_ = ch.Qos(1, 0, false)
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.Publish(context.Background(), contracts.DriverCmdTripAccept, contracts.AmqpMessage{OwnerID: "driver-1", Data: json.RawMessage(`{"tripID":"t1"}`)})
	select {
	case d := <-deliveries:
		if d.Redelivered {
			t.Fatal("first delivery already marked redelivered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first consumer got nothing")
	}
	first.conn.Close() // the process dies; no ack was sent

	// A new consumer, as if the pod had been restarted.
	second := connectForTest(t)
	got := consumeInto(t, second, queue, func(Message) error { return nil })
	if msg := next(t, got); msg.OwnerID != "driver-1" || string(msg.Data) != `{"tripID":"t1"}` {
		t.Errorf("redelivered %+v", msg)
	}
}

// privateQueueShared is a named, non-exclusive queue that outlives the
// connection that declared it, like a real work queue; deleted after the test.
func privateQueueShared(t *testing.T, b *Broker, key string) string {
	t.Helper()
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	name := fmt.Sprintf("flagdown.test.redeliver.%d", time.Now().UnixNano())
	if _, err := ch.QueueDeclare(name, true, false, false, false, nil); err != nil { // RabbitMQ 4 refuses transient shared queues
		t.Fatal(err)
	}
	if err := ch.QueueBind(name, key, b.exchange, false, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup := connectForTest(t)
		c, err := cleanup.conn.Channel()
		if err == nil {
			_, _ = c.QueueDelete(name, false, false, false)
			c.Close()
		}
	})
	return name
}

// The consumer's handler runs inside the publisher's trace: the context
// crossed the broker in the message headers.
func TestTraceCrossesTheBroker(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	b := connectForTest(t)
	queue := privateQueue(t, b, contracts.TripEventCreated)

	traces := make(chan trace.TraceID, 1)
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ch.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		_ = consume(ctx, ch, queue, func(ctx context.Context, _ Message) error {
			traces <- trace.SpanContextFromContext(ctx).TraceID()
			return nil
		})
	}()

	pubCtx, span := otel.Tracer("test").Start(context.Background(), "request")
	if err := b.Publish(pubCtx, contracts.TripEventCreated, contracts.AmqpMessage{OwnerID: "rider-1", Data: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	span.End()

	select {
	case got := <-traces:
		if got != span.SpanContext().TraceID() {
			t.Errorf("handler ran in trace %s, want the publisher's %s", got, span.SpanContext().TraceID())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("message never consumed")
	}
}
