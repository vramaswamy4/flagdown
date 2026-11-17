package grpc

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	pb "flagdown/shared/proto/trip"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestToStatus(t *testing.T) {
	tests := []struct {
		err  error
		want codes.Code
	}{
		{domain.ErrInvalidCoordinates, codes.InvalidArgument},
		{domain.ErrRouteNotFound, codes.NotFound},
		{domain.ErrFareNotFound, codes.NotFound},
		{domain.ErrFareNotOwned, codes.PermissionDenied},
		{domain.ErrRoutingUnavailable, codes.Unavailable},
		{fmt.Errorf("OSRM request: %w", context.DeadlineExceeded), codes.DeadlineExceeded},
		{fmt.Errorf("OSRM request: %w", context.Canceled), codes.Canceled},
		// Wrapping must not hide the cause.
		{fmt.Errorf("get ride fare abc: %w", domain.ErrFareNotFound), codes.NotFound},
		{errors.New("disk on fire"), codes.Internal},
	}

	for _, tt := range tests {
		t.Run(tt.err.Error(), func(t *testing.T) {
			if got := status.Code(toStatus(tt.err, "op")); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInternalErrorsDontLeakDetails(t *testing.T) {
	st, _ := status.FromError(toStatus(errors.New("mongo password is hunter2"), "create trip"))
	if st.Message() != "create trip failed" {
		t.Errorf("message %q exposes the underlying error", st.Message())
	}
}

// The handler has no service here, so reaching it would panic: these requests
// must be rejected before that.
func TestRejectsIncompleteRequests(t *testing.T) {
	h := &gRPCHandler{}
	ctx := context.Background()

	previews := []*pb.PreviewTripRequest{
		{UserID: "u1", EndLocation: &pb.Coordinate{}},   // no pickup
		{UserID: "u1", StartLocation: &pb.Coordinate{}}, // no destination
		{StartLocation: &pb.Coordinate{}, EndLocation: &pb.Coordinate{}},
	}
	for _, req := range previews {
		if _, err := h.PreviewTrip(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("PreviewTrip(%v): got %v, want InvalidArgument", req, err)
		}
	}

	if _, err := h.CreateTrip(ctx, &pb.CreateTripRequest{UserID: "u1"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateTrip without a fare: got %v, want InvalidArgument", err)
	}
}
