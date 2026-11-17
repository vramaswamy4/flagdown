package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	pb "flagdown/shared/proto/driver"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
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

type wsHandlers struct {
	driverService pb.DriverServiceClient
}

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

	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

// drivers registers the driver with the driver service for as long as the
// socket is open, and forwards the positions it reports.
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

	if err := conn.WriteJSON(contracts.WSMessage{Type: contracts.DriverCmdRegister, Data: reg.GetDriver()}); err != nil {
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
			h.updateLocation(r.Context(), driverID, msg.Data)
		default:
			log.Printf("driver %s: ignoring message type %q", driverID, msg.Type)
		}
	}
}

// The web app sends {"location": {...}, "geohash": "..."}. The geohash is
// recomputed by the driver service rather than trusted.
type driverLocationData struct {
	Location *struct {
		Latitude  float64 `json:"latitude"`
		Longitude float64 `json:"longitude"`
	} `json:"location"`
}

func (h *wsHandlers) updateLocation(ctx context.Context, driverID string, raw json.RawMessage) {
	var data driverLocationData
	if err := json.Unmarshal(raw, &data); err != nil || data.Location == nil {
		log.Printf("driver %s: malformed location message", driverID)
		return
	}

	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	_, err := h.driverService.UpdateDriverLocation(ctx, &pb.UpdateDriverLocationRequest{
		DriverID: driverID,
		Location: &pb.Location{Latitude: data.Location.Latitude, Longitude: data.Location.Longitude},
	})
	if err != nil {
		log.Printf("driver %s: update location: %v", driverID, err)
	}
}
