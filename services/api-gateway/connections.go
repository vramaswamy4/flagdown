package main

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel/trace"
)

const writeTimeout = 5 * time.Second

// connections maps each connected user to their socket. Broker deliveries and
// the socket's own handler both write to a socket, and gorilla allows only one
// writer at a time, so every write goes through the client's lock.
type connections struct {
	mu    sync.RWMutex
	users map[string]*client
}

type client struct {
	conn    *websocket.Conn
	writeMu sync.Mutex

	// The trace each open offer to this driver arrived on, by trip ID, so the
	// driver's answer continues the ride's trace rather than starting one.
	offersMu sync.Mutex
	offers   map[string]trace.SpanContext
}

func newConnections() *connections {
	return &connections{users: make(map[string]*client)}
}

// add registers userID's socket, replacing any earlier one.
func (c *connections) add(userID string, conn *websocket.Conn) *client {
	cl := &client{conn: conn}
	c.mu.Lock()
	c.users[userID] = cl
	c.mu.Unlock()
	return cl
}

// remove forgets userID's socket, unless a newer one has replaced it.
func (c *connections) remove(userID string, cl *client) {
	c.mu.Lock()
	if c.users[userID] == cl {
		delete(c.users, userID)
	}
	c.mu.Unlock()
}

// send writes msg as JSON to userID's socket. It reports false if the user
// isn't connected to this gateway, which is normal with several replicas.
func (c *connections) send(userID string, msg any) bool {
	c.mu.RLock()
	cl, ok := c.users[userID]
	c.mu.RUnlock()
	if !ok {
		return false
	}
	return cl.write(msg) == nil
}

// sendOffer delivers an offer to the driver's socket and remembers the trace
// it arrived on. It reports false if the driver isn't connected here.
func (c *connections) sendOffer(driverID, tripID string, sc trace.SpanContext, msg any) bool {
	c.mu.RLock()
	cl, ok := c.users[driverID]
	c.mu.RUnlock()
	if !ok {
		return false
	}
	cl.offersMu.Lock()
	if cl.offers == nil {
		cl.offers = make(map[string]trace.SpanContext)
	}
	cl.offers[tripID] = sc
	cl.offersMu.Unlock()
	return cl.write(msg) == nil
}

// takeOffer returns the trace an offer for tripID arrived on, and forgets it.
// It's invalid if there was none, such as after the driver reconnected.
func (cl *client) takeOffer(tripID string) trace.SpanContext {
	cl.offersMu.Lock()
	defer cl.offersMu.Unlock()
	sc := cl.offers[tripID]
	delete(cl.offers, tripID)
	return sc
}

// write sends msg with a deadline, so one stalled browser can't hold up the
// broker deliveries for everyone else.
func (cl *client) write(msg any) error {
	cl.writeMu.Lock()
	defer cl.writeMu.Unlock()
	_ = cl.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return cl.conn.WriteJSON(msg)
}
