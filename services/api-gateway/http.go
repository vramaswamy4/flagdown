package main

import (
	"encoding/json"
	"flagdown/shared/contracts"
	pb "flagdown/shared/proto/trip"
	"log"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxRequestBody = 1 << 20 // trip requests are a few hundred bytes

// tripHandlers serves the trip endpoints. One gRPC client is shared by every
// request: grpc-go multiplexes calls over a single HTTP/2 connection.
type tripHandlers struct {
	trip pb.TripServiceClient
}

func (h *tripHandlers) startTrip(w http.ResponseWriter, r *http.Request) {
	var req startTripRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.UserID == "" || req.RideFareID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "userID and rideFareID are required")
		return
	}

	trip, err := h.trip.CreateTrip(r.Context(), req.toProto())
	if err != nil {
		writeGRPCError(w, "start trip", err)
		return
	}

	writeJSON(w, http.StatusCreated, contracts.APIResponse{Data: trip})
}

func (h *tripHandlers) previewTrip(w http.ResponseWriter, r *http.Request) {
	var req previewTripRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.UserID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "userID is required")
		return
	}

	preview, err := h.trip.PreviewTrip(r.Context(), req.toProto())
	if err != nil {
		writeGRPCError(w, "preview trip", err)
		return
	}

	writeJSON(w, http.StatusCreated, contracts.APIResponse{Data: preview})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return false
	}
	return true
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, contracts.APIResponse{Error: &contracts.APIError{Code: code, Message: message}})
}

// writeGRPCError turns a trip-service error into an HTTP response. The service
// already chose a status code for each failure; this maps it to its HTTP
// equivalent. Server-side failures are logged here and their details withheld.
func writeGRPCError(w http.ResponseWriter, op string, err error) {
	st := status.Convert(err)
	httpStatus, code := httpStatusFor(st.Code())

	message := st.Message()
	if httpStatus >= 500 {
		log.Printf("%s: %v", op, err)
		if httpStatus == http.StatusInternalServerError {
			message = op + " failed"
		}
	}
	writeError(w, httpStatus, code, message)
}

func httpStatusFor(c codes.Code) (int, string) {
	switch c {
	case codes.InvalidArgument:
		return http.StatusBadRequest, "invalid_argument"
	case codes.NotFound:
		return http.StatusNotFound, "not_found"
	case codes.PermissionDenied:
		return http.StatusForbidden, "permission_denied"
	case codes.Unavailable:
		return http.StatusServiceUnavailable, "unavailable"
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout, "timeout"
	case codes.Canceled:
		// The client has already gone; nginx's 499 says so in the logs.
		return 499, "canceled"
	default:
		return http.StatusInternalServerError, "internal"
	}
}
