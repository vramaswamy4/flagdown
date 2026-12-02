package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	"log"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// The ops map reads three things from the gateway: every driver's position
// (the same stream riders' maps come from), recent trips for the demand
// heatmap and the replay list, and a replay of one trip's positions from
// Kafka.
//
// Recent trips are kept in memory, built from the trip events every gateway
// replica already receives. Each replica has the same list, and a restarted
// one starts empty: this is a live operations view, and the history it would
// need lives in MongoDB (trips) and Kafka (positions).

const (
	maxRecentTrips = 1000
	// How long after assignment a replay reads: the simulator's trips take a
	// few minutes. Payment completes a trip right after assignment, before any
	// driving, so there's no drop-off time to end the replay at.
	replayWindow = 20 * time.Minute
)

// opsTrip is one trip as the ops map shows it.
type opsTrip struct {
	ID          string       `json:"id"`
	RiderID     string       `json:"riderID"`
	PackageSlug string       `json:"packageSlug"`
	Pickup      *coordinate  `json:"pickup"`
	Route       []coordinate `json:"route"`
	Status      string       `json:"status"` // requested, assigned, no_drivers, completed
	DriverID    string       `json:"driverID,omitempty"`
	RequestedAt time.Time    `json:"requestedAt"`
	AssignedAt  *time.Time   `json:"assignedAt,omitempty"`
}

type recentTrips struct {
	mu    sync.Mutex
	byID  map[string]*opsTrip
	order []string // oldest first
}

func newRecentTrips() *recentTrips {
	return &recentTrips{byID: make(map[string]*opsTrip)}
}

// record updates the list from a trip event. It never fails the delivery: the
// notification to the rider matters more than the ops view.
func (rt *recentTrips) record(_ context.Context, msg messaging.Message) error {
	switch msg.RoutingKey {
	case contracts.TripEventCreated, contracts.TripEventDriverAssigned, contracts.TripEventNoDriversFound, contracts.TripEventCompleted:
	default:
		return nil
	}
	var event contracts.TripEventData
	if err := json.Unmarshal(msg.Data, &event); err != nil || event.Trip.GetId() == "" {
		return nil
	}
	at := msg.PublishedAt
	if at.IsZero() {
		at = time.Now()
	}
	trip := event.Trip

	rt.mu.Lock()
	defer rt.mu.Unlock()
	t, ok := rt.byID[trip.GetId()]
	if !ok {
		t = &opsTrip{ID: trip.GetId(), RiderID: trip.GetUserID(), PackageSlug: trip.GetSelectFare().GetPackageSlug(), Status: "requested", RequestedAt: at}
		for _, g := range trip.GetRoute().GetGeometry() {
			for _, c := range g.GetCoordinates() {
				t.Route = append(t.Route, coordinate{c.GetLatitude(), c.GetLongitude()})
			}
		}
		if len(t.Route) > 0 {
			t.Pickup = &t.Route[0]
		}
		rt.byID[t.ID] = t
		rt.order = append(rt.order, t.ID)
		if len(rt.order) > maxRecentTrips {
			delete(rt.byID, rt.order[0])
			rt.order = rt.order[1:]
		}
	}
	switch msg.RoutingKey {
	case contracts.TripEventDriverAssigned:
		t.Status, t.DriverID = "assigned", trip.GetDriver().GetId()
		t.AssignedAt = &at
	case contracts.TripEventNoDriversFound:
		t.Status = "no_drivers"
	case contracts.TripEventCompleted:
		t.Status = "completed"
	}
	return nil
}

// since returns copies of the trips requested at or after from, newest first.
func (rt *recentTrips) since(from time.Time) []opsTrip {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := []opsTrip{}
	for i := len(rt.order) - 1; i >= 0; i-- {
		t := rt.byID[rt.order[i]]
		if t.RequestedAt.Before(from) {
			break
		}
		out = append(out, *t)
	}
	return out
}

func (rt *recentTrips) get(id string) (opsTrip, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	t, ok := rt.byID[id]
	if !ok {
		return opsTrip{}, false
	}
	return *t, true
}

// both runs every handler on a message, returning the first error.
func both(handlers ...messaging.Handler) messaging.Handler {
	return func(ctx context.Context, msg messaging.Message) error {
		var first error
		for _, h := range handlers {
			if err := h(ctx, msg); err != nil && first == nil {
				first = err
			}
		}
		return first
	}
}

// PositionReplayer reads one driver's positions over a time window.
type PositionReplayer interface {
	Replay(ctx context.Context, driverID string, from, to time.Time) ([]contracts.DriverPosition, error)
}

type opsHandlers struct {
	trips    *recentTrips
	nearby   *nearby
	replayer PositionReplayer
}

// listTrips serves the trips requested in the last `minutes` (default 60).
func (h *opsHandlers) listTrips(w http.ResponseWriter, r *http.Request) {
	minutes := 60
	if m, err := strconv.Atoi(r.URL.Query().Get("minutes")); err == nil && m > 0 && m <= 24*60 {
		minutes = m
	}
	writeJSON(w, http.StatusOK, contracts.APIResponse{Data: h.trips.since(time.Now().Add(-time.Duration(minutes) * time.Minute))})
}

type replayResponse struct {
	Trip      opsTrip                    `json:"trip"`
	Positions []contracts.DriverPosition `json:"positions"`
}

// replayTrip reads the assigned driver's positions from Kafka, from when the
// trip was requested until replayWindow after assignment (or now, if sooner).
func (h *opsHandlers) replayTrip(w http.ResponseWriter, r *http.Request) {
	trip, ok := h.trips.get(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", "no recent trip with that ID")
		return
	}
	if trip.AssignedAt == nil {
		writeError(w, http.StatusConflict, "not_assigned", "the trip has no driver to replay")
		return
	}
	to := trip.AssignedAt.Add(replayWindow)
	if now := time.Now(); to.After(now) {
		to = now
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	positions, err := h.replayer.Replay(ctx, trip.DriverID, trip.RequestedAt, to)
	if err != nil {
		log.Printf("replay trip %s: %v", trip.ID, err)
		writeError(w, http.StatusBadGateway, "replay_failed", "couldn't read positions from Kafka")
		return
	}
	writeJSON(w, http.StatusOK, contracts.APIResponse{Data: replayResponse{Trip: trip, Positions: positions}})
}

// opsSocket streams every driver's latest position, every couple of seconds.
// The ops map is read-only, so nothing it sends is acted on.
func (h *opsHandlers) opsSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(maxWSMessage)
	cl := &client{conn: conn}
	openSockets.WithLabelValues("ops").Inc()
	defer openSockets.WithLabelValues("ops").Dec()

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	send := func() error {
		return cl.write(contracts.WSMessage{Type: contracts.OpsDrivers, Data: h.nearby.all(time.Now())})
	}
	if send() != nil {
		return
	}
	tick := time.NewTicker(nearbyEvery)
	defer tick.Stop()
	for {
		select {
		case <-closed:
			return
		case <-tick.C:
			if err := send(); err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					log.Printf("ops socket: %v", err)
				}
				return
			}
		}
	}
}

// all returns every driver heard from recently, sorted by ID so the map's
// markers keep a stable order.
func (n *nearby) all(now time.Time) []nearbyDriver {
	n.mu.Lock()
	defer n.mu.Unlock()
	cutoff := now.Add(-nearbyStaleAfter)
	out := []nearbyDriver{}
	for _, p := range n.drivers {
		if p.At.Before(cutoff) {
			continue
		}
		out = append(out, toNearbyDriver(p))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
