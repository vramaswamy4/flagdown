package grpc

import (
	"context"
	"flagdown/services/driver-service/internal/index"
	"flagdown/services/driver-service/internal/service"
	pb "flagdown/shared/proto/driver"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newHandler() *handler {
	return &handler{service: service.New(index.NewMemory())}
}

func TestRegisterUpdateUnregister(t *testing.T) {
	h := newHandler()
	ctx := context.Background()

	reg, err := h.RegisterDriver(ctx, &pb.RegisterDriverRequest{DriverID: "d1", PackageSlug: "sedan"})
	if err != nil {
		t.Fatal(err)
	}
	if reg.GetDriver().GetName() == "" || reg.GetDriver().GetLocation() != nil {
		t.Errorf("fresh registration = %v, want a named driver with no location yet", reg.GetDriver())
	}

	upd, err := h.UpdateDriverLocation(ctx, &pb.UpdateDriverLocationRequest{
		DriverID: "d1",
		Location: &pb.Location{Latitude: 37.7749, Longitude: -122.4194},
	})
	if err != nil {
		t.Fatal(err)
	}
	// 9q8yyk8 is the 7-character geohash of that point in San Francisco.
	if upd.GetDriver().GetGeohash() != "9q8yyk8" {
		t.Errorf("geohash = %q, want 9q8yyk8", upd.GetDriver().GetGeohash())
	}

	if _, err := h.UnregisterDriver(ctx, &pb.UnregisterDriverRequest{DriverID: "d1"}); err != nil {
		t.Fatal(err)
	}
	_, err = h.UpdateDriverLocation(ctx, &pb.UpdateDriverLocationRequest{
		DriverID: "d1",
		Location: &pb.Location{Latitude: 37.7749, Longitude: -122.4194},
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("update after unregister: got %v, want NotFound", err)
	}
}

func TestBadRequestsAreInvalidArgument(t *testing.T) {
	h := newHandler()
	ctx := context.Background()

	if _, err := h.RegisterDriver(ctx, &pb.RegisterDriverRequest{DriverID: "d1", PackageSlug: "boat"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("unknown package: got %v", err)
	}
	if _, err := h.RegisterDriver(ctx, &pb.RegisterDriverRequest{PackageSlug: "sedan"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("no driver ID: got %v", err)
	}
	if _, err := h.UpdateDriverLocation(ctx, &pb.UpdateDriverLocationRequest{DriverID: "d1"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("missing location: got %v", err)
	}
}
