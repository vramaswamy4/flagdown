package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	pb "flagdown/shared/proto/driver"
	"log"
	"net/http"
	"time"

	"flagdown/shared/tracing"

	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/status"
)

const (
	maxWSMessage = 64 << 10 // client messages are small JSON objects
	rpcTimeout   = 5 * time.Second
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // the web app is served from another origin in development
	},
}

// Publisher sends a message to the broker.
type Publisher interface {
	Publish(ctx context.Context, routingKey string, msg contracts.AmqpMessage) error
}

type wsHandlers struct {
	driverService pb.DriverServiceClient
	conns         *connections
	broker        Publisher
	positions     PositionPublisher
	nearby        *nearby
}

// riders holds a rider's socket open so trip updates can be pushed to it. The
// rider reports where they are, and from then on the socket is also sent the
// drivers around that point.
func (h *wsHandlers) riders(w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Query().Get("userID")
	if userID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "userID is required")
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("rider %s: upgrade: %v", userID, err) // Upgrade has already replied
		return
	}
	defer conn.Close()
	conn.SetReadLimit(maxWSMessage)

	cl := h.conns.add(userID, conn)
	defer h.conns.remove(userID, cl)
	defer h.nearby.removeRider(userID, cl)
	openSockets.WithLabelValues("rider").Inc()
	defer openSockets.WithLabelValues("rider").Dec()

	// Reading is also how a closed socket is noticed.
	for {
		var msg contracts.WSDriverMessage
		if err := conn.ReadJSON(&msg); err != nil {
			return
		}
		if msg.Type != contracts.DriverCmdLocation {
			continue
		}
		lat, lon, ok := parseLocation(msg.Data)
		if !ok {
			log.Printf("rider %s: malformed location message", userID)
			continue
		}
		h.nearby.setRider(userID, cl, lat, lon)
	}
}

// drivers registers the driver with the driver service for as long as the
// socket is open, forwards the positions it reports, and publishes the
// driver's answers to trip offers.
func (h *wsHandlers) drivers(w http.ResponseWriter, r *http.Request) {
	// Validate before upgrading: until the upgrade, a bad request can still get
	// a readable HTTP 400; after it, the only answer left is closing the socket.
	q := r.URL.Query()
	driverID, packageSlug := q.Get("userID"), q.Get("packageSlug")
	if driverID == "" || packageSlug == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "userID and packageSlug are required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	reg, err := h.driverService.RegisterDriver(ctx, &pb.RegisterDriverRequest{DriverID: driverID, PackageSlug: packageSlug})
	cancel()
	if err != nil {
		httpStatus, code := httpStatusFor(status.Code(err))
		if httpStatus >= 500 {
			log.Printf("driver %s: register: %v", driverID, err)
		}
		writeError(w, httpStatus, code, status.Convert(err).Message())
		return
	}

	// From here the driver is online, so it must be taken offline however the
	// connection ends. The request's context is no use for that: it may already
	// be cancelled.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		defer cancel()
		if _, err := h.driverService.UnregisterDriver(ctx, &pb.UnregisterDriverRequest{DriverID: driverID}); err != nil {
			log.Printf("driver %s: unregister: %v", driverID, err)
		}
	}()

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("driver %s: upgrade: %v", driverID, err)
		return
	}
	defer conn.Close()
	conn.SetReadLimit(maxWSMessage)

	cl := h.conns.add(driverID, conn)
	defer h.conns.remove(driverID, cl)
	openSockets.WithLabelValues("driver").Inc()
	defer openSockets.WithLabelValues("driver").Dec()

	if err := cl.write(contracts.WSMessage{Type: contracts.DriverCmdRegister, Data: reg.GetDriver()}); err != nil {
		log.Printf("driver %s: send registration: %v", driverID, err)
		return
	}

	for {
		var msg contracts.WSDriverMessage
		if err := conn.ReadJSON(&msg); err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Printf("driver %s: read: %v", driverID, err)
			}
			return
		}

		switch msg.Type {
		case contracts.DriverCmdLocation:
			h.publishPosition(r.Context(), driverID, packageSlug, msg.Data)
		case contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline:
			h.answerOffer(r.Context(), cl, driverID, msg.Type, msg.Data)
		default:
			log.Printf("driver %s: ignoring message type %q", driverID, msg.Type)
		}
	}
}

// Drivers and riders both send {"location": {...}}; a driver's message also
// has a geohash, which isn't trusted. A driver's package comes from their
// socket's registration, not the message.
type driverLocationData struct {
	Location *struct {
		Latitude  float64 `json:"latitude"`
		Longitude float64 `json:"longitude"`
	} `json:"location"`
}

// parseLocation reads a location message's point and checks it's on the globe.
func parseLocation(raw json.RawMessage) (lat, lon float64, ok bool) {
	var data driverLocationData
	if err := json.Unmarshal(raw, &data); err != nil || data.Location == nil {
		return 0, 0, false
	}
	lat, lon = data.Location.Latitude, data.Location.Longitude
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return 0, 0, false
	}
	return lat, lon, true
}

func (h *wsHandlers) publishPosition(ctx context.Context, driverID, packageSlug string, raw json.RawMessage) {
	lat, lon, ok := parseLocation(raw)
	if !ok {
		log.Printf("driver %s: malformed location message", driverID)
		return
	}
	h.positions.PublishPosition(ctx, contracts.DriverPosition{
		DriverID: driverID, PackageSlug: packageSlug, Latitude: lat, Longitude: lon, At: time.Now(),
	})
}

// answerOffer publishes the driver's accept or decline for the trip service.
// The driver in the message has to be the one on this socket: otherwise any
// driver could accept trips on another's behalf.
func (h *wsHandlers) answerOffer(ctx context.Context, cl *client, driverID, routingKey string, raw json.RawMessage) {
	var data contracts.DriverTripResponseData
	if err := json.Unmarshal(raw, &data); err != nil || data.TripID == "" {
		log.Printf("driver %s: malformed %s", driverID, routingKey)
		return
	}
	if data.Driver.GetId() != driverID {
		log.Printf("driver %s: %s names driver %q; ignored", driverID, routingKey, data.Driver.GetId())
		return
	}

	// Continue the trace the offer came on: the answer is the next step of the
	// same ride, however long the driver took to give it.
	if sc := cl.takeOffer(data.TripID); sc.IsValid() {
		ctx = trace.ContextWithRemoteSpanContext(ctx, sc)
	}
	ctx, span := tracing.Start(ctx, "driver answered "+routingKey, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("flagdown.trip_id", data.TripID), attribute.String("flagdown.driver_id", driverID)))
	defer span.End()

	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := h.broker.Publish(ctx, routingKey, contracts.AmqpMessage{OwnerID: driverID, Data: raw}); err != nil {
		log.Printf("driver %s: publish %s for trip %s: %v", driverID, routingKey, data.TripID, err)
	}
}
