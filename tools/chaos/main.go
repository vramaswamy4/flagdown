// Command chaos kills the trip service in the middle of a ride and checks the
// ride still completes, exactly once.
//
// With a trip offered to a driver and not yet answered, it deletes the
// trip-service pod, has the driver accept while no trip service exists, and
// asserts that:
//
//  1. Kubernetes replaces the pod;
//  2. the accept waits in the durable queue while nothing consumes it;
//  3. the replacement assigns the driver and the rider's socket is told;
//  4. nothing was applied twice: the trip document was written exactly three
//     times (created, offered, assigned).
//
// It runs against the local cluster through Tilt's port-forwards:
//
//	make chaos
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var (
	gateway  = flag.String("gateway", "http://localhost:8081", "API gateway")
	rabbitmq = flag.String("rabbitmq", "amqp://flagdown:flagdown@localhost:5672/", "RabbitMQ")
	mongoURI = flag.String("mongo", "mongodb://localhost:27017", "MongoDB")
	database = flag.String("database", "flagdown", "MongoDB database")
)

const responseQueue = "driver_trip_response"

// The pickup is in San Francisco; the driver waits right there.
var (
	pickup      = map[string]float64{"latitude": 37.7749, "longitude": -122.4194}
	destination = map[string]float64{"latitude": 37.7900, "longitude": -122.4000}
)

func main() {
	flag.Parse()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	run := fmt.Sprintf("%d", time.Now().Unix())
	driverID, riderID := "chaos-driver-"+run, "chaos-rider-"+run

	step("Connecting a luxury driver and a rider through the gateway")
	driver := dial(fmt.Sprintf("%s/ws/drivers?userID=%s&packageSlug=luxury", wsURL(), driverID))
	defer driver.Close()
	driver.expect("driver.cmd.register", 5*time.Second)
	driver.send(map[string]any{"type": "driver.cmd.location", "data": map[string]any{"location": pickup}})

	rider := dial(fmt.Sprintf("%s/ws/riders?userID=%s", wsURL(), riderID))
	defer rider.Close()

	step("Requesting a luxury ride")
	tripID := requestRide(riderID)
	rider.expect("trip.event.created", 5*time.Second)
	offer := driver.expect("driver.cmd.trip_request", 10*time.Second)
	var offered struct {
		Trip struct {
			ID string `json:"id"`
		} `json:"trip"`
	}
	_ = json.Unmarshal(offer, &offered)
	if offered.Trip.ID != tripID {
		fail("driver was offered trip %q, want %q", offered.Trip.ID, tripID)
	}
	pass("trip %s offered to %s", tripID, driverID)

	broker := connectBroker()
	defer broker.Close()

	step("Killing the trip service with the offer unanswered")
	oldPod := tripServicePod("")
	kubectl("delete", "pod", oldPod, "--wait=false")
	waitFor("the trip service to stop consuming", 30*time.Second, func() bool {
		_, consumers := broker.depth()
		return consumers == 0
	})
	pass("pod %s deleted; nothing is consuming %s", oldPod, responseQueue)

	step("Driver accepts while no trip service exists")
	driver.send(map[string]any{"type": "driver.cmd.trip_accept", "data": map[string]any{
		"tripID": tripID, "riderID": riderID, "driver": map[string]any{"id": driverID},
	}})
	waitFor("the accept to be queued", 10*time.Second, func() bool {
		ready, consumers := broker.depth()
		return ready >= 1 && consumers == 0
	})
	pass("assertion 2: the accept is waiting in the durable %s queue, with no consumer", responseQueue)

	step("Waiting for Kubernetes to replace the pod")
	var newPod string
	waitFor("a new ready trip-service pod", 60*time.Second, func() bool {
		newPod = tripServicePod(oldPod)
		return newPod != ""
	})
	pass("assertion 1: replaced by %s", newPod)

	assigned := rider.expect("trip.event.driver_assigned", 30*time.Second)
	var trip struct {
		ID     string `json:"id"`
		Driver struct {
			ID string `json:"id"`
		} `json:"driver"`
	}
	_ = json.Unmarshal(assigned, &trip)
	if trip.ID != tripID || trip.Driver.ID != driverID {
		fail("rider was told %s / driver %q, want %s / %s", trip.ID, trip.Driver.ID, tripID, driverID)
	}
	waitFor("the queue to drain", 10*time.Second, func() bool {
		ready, consumers := broker.depth()
		return ready == 0 && consumers >= 1
	})
	pass("assertion 3: the replacement assigned %s and the rider's socket was told", driverID)

	step("Checking nothing was applied twice")
	status, assignedTo, version := storedTrip(ctx, tripID)
	if status != "driver_assigned" || assignedTo != driverID {
		fail("stored trip is %s with driver %q", status, assignedTo)
	}
	if version != 3 {
		fail("trip document was written %d times, want 3 (created, offered, assigned)", version)
	}
	pass("assertion 4: written exactly 3 times (created, offered, assigned)")

	fmt.Printf("\nPASS: the ride survived losing the trip service (%.1fs)\n", time.Since(start).Seconds())
}

// --- the ride ------------------------------------------------------------

func requestRide(riderID string) string {
	var preview struct {
		Data struct {
			RideFares []struct {
				ID          string `json:"id"`
				PackageSlug string `json:"packageSlug"`
			} `json:"rideFares"`
		} `json:"data"`
	}
	post("/trip/preview", map[string]any{"userID": riderID, "pickup": pickup, "destination": destination}, &preview)

	var fareID string
	for _, f := range preview.Data.RideFares {
		if f.PackageSlug == "luxury" {
			fareID = f.ID
		}
	}
	if fareID == "" {
		fail("preview returned no luxury fare")
	}

	var started struct {
		Data struct {
			TripID string `json:"tripID"`
		} `json:"data"`
	}
	post("/trip/start", map[string]any{"userID": riderID, "rideFareID": fareID}, &started)
	return started.Data.TripID
}

func post(path string, body, out any) {
	b, _ := json.Marshal(body)
	resp, err := http.Post(*gateway+path, "application/json", strings.NewReader(string(b)))
	if err != nil {
		fail("POST %s: %v (is `tilt up` running?)", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		fail("POST %s: HTTP %d", path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		fail("POST %s: %v", path, err)
	}
}

// --- sockets ---------------------------------------------------------------

type socket struct {
	*websocket.Conn
	msgs chan wsMessage
}

type wsMessage struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

func wsURL() string { return "ws" + strings.TrimPrefix(*gateway, "http") }

func dial(url string) *socket {
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		fail("connect %s: %v", url, err)
	}
	s := &socket{Conn: conn, msgs: make(chan wsMessage, 32)}
	go func() {
		for {
			var m wsMessage
			if err := conn.ReadJSON(&m); err != nil {
				close(s.msgs)
				return
			}
			s.msgs <- m
		}
	}()
	return s
}

func (s *socket) send(msg any) {
	if err := s.WriteJSON(msg); err != nil {
		fail("send: %v", err)
	}
}

// expect waits for a message of the given type, skipping others.
func (s *socket) expect(msgType string, timeout time.Duration) json.RawMessage {
	deadline := time.After(timeout)
	for {
		select {
		case m, ok := <-s.msgs:
			if !ok {
				fail("socket closed waiting for %s", msgType)
			}
			if m.Type == msgType {
				return m.Data
			}
		case <-deadline:
			fail("no %s within %s", msgType, timeout)
		}
	}
}

// --- RabbitMQ, Kubernetes, MongoDB ---------------------------------------

type brokerConn struct {
	conn *amqp.Connection
	ch   *amqp.Channel
}

func connectBroker() *brokerConn {
	conn, err := amqp.Dial(*rabbitmq)
	if err != nil {
		fail("connect to RabbitMQ: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		fail("open channel: %v", err)
	}
	return &brokerConn{conn: conn, ch: ch}
}

func (b *brokerConn) Close() { b.conn.Close() }

// depth reads the queue's live counts. The management UI's numbers are
// sampled every few seconds; a passive declare asks the broker directly.
func (b *brokerConn) depth() (ready, consumers int) {
	q, err := b.ch.QueueDeclarePassive(responseQueue, true, false, false, false, nil)
	if err != nil {
		fail("inspect %s: %v", responseQueue, err)
	}
	return q.Messages, q.Consumers
}

// tripServicePod returns a ready trip-service pod other than except, or "".
func tripServicePod(except string) string {
	out := kubectl("get", "pods", "-l", "app=trip-service", "-o",
		`jsonpath={range .items[*]}{.metadata.name} {.metadata.deletionTimestamp} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}`)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		f := strings.Fields(line)
		// A terminating pod has a deletion timestamp, making three fields.
		if len(f) == 2 && f[0] != except && f[1] == "True" {
			return f[0]
		}
	}
	return ""
}

func kubectl(args ...string) string {
	out, err := exec.Command("kubectl", args...).CombinedOutput()
	if err != nil {
		fail("kubectl %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

func storedTrip(ctx context.Context, tripID string) (status, driverID string, version int64) {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(*mongoURI))
	if err != nil {
		fail("connect to MongoDB: %v", err)
	}
	defer client.Disconnect(context.Background())

	oid, err := primitive.ObjectIDFromHex(tripID)
	if err != nil {
		fail("trip ID %q: %v", tripID, err)
	}
	var doc struct {
		Status  string `bson:"status"`
		Version int64  `bson:"version"`
		Driver  struct {
			ID string `bson:"id"`
		} `bson:"driver"`
	}
	if err := client.Database(*database).Collection("trips").FindOne(ctx, bson.M{"_id": oid}).Decode(&doc); err != nil {
		fail("read trip %s: %v", tripID, err)
	}
	return doc.Status, doc.Driver.ID, doc.Version
}

// --- output ----------------------------------------------------------------

func waitFor(what string, timeout time.Duration, cond func() bool) {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			fail("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func step(format string, args ...any) { fmt.Printf("\n▸ "+format+"\n", args...) }
func pass(format string, args ...any) { fmt.Printf("  ✓ "+format+"\n", args...) }

func fail(format string, args ...any) {
	fmt.Printf("  ✗ "+format+"\n\nFAIL\n", args...)
	os.Exit(1)
}
