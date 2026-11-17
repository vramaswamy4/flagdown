package grpc

import (
	"context"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/services/driver-service/internal/service"
	pb "flagdown/shared/proto/driver"
	"log"

	"github.com/mmcloughlin/geohash"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type handler struct {
	pb.UnimplementedDriverServiceServer

	service *service.Service
}

func Register(server *grpc.Server, svc *service.Service) {
	pb.RegisterDriverServiceServer(server, &handler{service: svc})
}

func (h *handler) RegisterDriver(ctx context.Context, req *pb.RegisterDriverRequest) (*pb.RegisterDriverResponse, error) {
	d, err := h.service.Register(ctx, req.GetDriverID(), req.GetPackageSlug())
	if err != nil {
		return nil, toStatus(err, "register driver")
	}
	log.Printf("driver %s online: %s, %s, %s", d.ID, d.PackageSlug, d.Name, d.CarPlate)
	return &pb.RegisterDriverResponse{Driver: toProto(d)}, nil
}

func (h *handler) UnregisterDriver(ctx context.Context, req *pb.UnregisterDriverRequest) (*pb.UnregisterDriverResponse, error) {
	if err := h.service.Unregister(ctx, req.GetDriverID()); err != nil {
		return nil, toStatus(err, "unregister driver")
	}
	log.Printf("driver %s offline", req.GetDriverID())
	return &pb.UnregisterDriverResponse{}, nil
}

func (h *handler) UpdateDriverLocation(ctx context.Context, req *pb.UpdateDriverLocationRequest) (*pb.UpdateDriverLocationResponse, error) {
	if req.GetLocation() == nil {
		return nil, status.Error(codes.InvalidArgument, "location is required")
	}
	loc := domain.Location{Latitude: req.GetLocation().GetLatitude(), Longitude: req.GetLocation().GetLongitude()}

	d, err := h.service.UpdateLocation(ctx, req.GetDriverID(), loc)
	if err != nil {
		return nil, toStatus(err, "update driver location")
	}
	return &pb.UpdateDriverLocationResponse{Driver: toProto(d)}, nil
}

func toProto(d *domain.Driver) *pb.Driver {
	out := &pb.Driver{
		Id:             d.ID,
		Name:           d.Name,
		ProfilePicture: d.ProfilePicture,
		CarPlate:       d.CarPlate,
		PackageSlug:    d.PackageSlug,
	}
	if d.Location != nil {
		out.Location = &pb.Location{Latitude: d.Location.Latitude, Longitude: d.Location.Longitude}
		// Derived for the web app's map, so it's computed here rather than stored.
		out.Geohash = geohash.EncodeWithPrecision(d.Location.Latitude, d.Location.Longitude, 7)
	}
	return out
}

func toStatus(err error, op string) error {
	var code codes.Code
	switch {
	case errors.Is(err, domain.ErrInvalidDriverID),
		errors.Is(err, domain.ErrInvalidPackage),
		errors.Is(err, domain.ErrInvalidLocation):
		code = codes.InvalidArgument
	case errors.Is(err, domain.ErrDriverNotFound):
		code = codes.NotFound
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	default:
		log.Printf("%s: %v", op, err)
		return status.Errorf(codes.Internal, "%s failed", op)
	}
	return status.Errorf(code, "%s: %v", op, err)
}
