package grpc

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	pb "flagdown/shared/proto/trip"
	"flagdown/shared/types"
	"log"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type gRPCHandler struct {
	pb.UnimplementedTripServiceServer

	service domain.TripService
}

func NewGRPCHandler(server *grpc.Server, service domain.TripService) *gRPCHandler {
	handler := &gRPCHandler{
		service: service,
	}

	pb.RegisterTripServiceServer(server, handler)
	return handler
}

func (h *gRPCHandler) CreateTrip(ctx context.Context, req *pb.CreateTripRequest) (*pb.CreateTripResponse, error) {
	if req.GetUserID() == "" || req.GetRideFareID() == "" {
		return nil, status.Error(codes.InvalidArgument, "userID and rideFareID are required")
	}

	rideFare, err := h.service.GetAndValidateFare(ctx, req.GetRideFareID(), req.GetUserID())
	if err != nil {
		return nil, toStatus(err, "validate ride fare")
	}

	trip, err := h.service.CreateTrip(ctx, rideFare)
	if err != nil {
		return nil, toStatus(err, "create trip")
	}

	return &pb.CreateTripResponse{
		TripID: trip.ID.Hex(),
	}, nil
}

func (h *gRPCHandler) PreviewTrip(ctx context.Context, req *pb.PreviewTripRequest) (*pb.PreviewTripResponse, error) {
	// A missing message field is nil; grpc-go doesn't recover handler panics,
	// so dereferencing it would take the whole service down.
	if req.GetUserID() == "" || req.GetStartLocation() == nil || req.GetEndLocation() == nil {
		return nil, status.Error(codes.InvalidArgument, "userID, startLocation and endLocation are required")
	}

	pickup := &types.Coordinate{
		Latitude:  req.GetStartLocation().GetLatitude(),
		Longitude: req.GetStartLocation().GetLongitude(),
	}
	destination := &types.Coordinate{
		Latitude:  req.GetEndLocation().GetLatitude(),
		Longitude: req.GetEndLocation().GetLongitude(),
	}

	route, err := h.service.GetRoute(ctx, pickup, destination)
	if err != nil {
		return nil, toStatus(err, "get route")
	}

	estimatedFares := h.service.EstimatePackagesPriceWithRoute(route)

	fares, err := h.service.GenerateTripFares(ctx, estimatedFares, req.GetUserID(), route)
	if err != nil {
		return nil, toStatus(err, "generate ride fares")
	}

	return &pb.PreviewTripResponse{
		Route:     route.ToProto(),
		RideFares: domain.ToRideFaresProto(fares),
	}, nil
}

// toStatus turns a service error into the gRPC status the gateway maps to an
// HTTP code. Anything unrecognised is logged and reported as Internal, without
// leaking its details to the caller.
func toStatus(err error, op string) error {
	var code codes.Code
	switch {
	case errors.Is(err, domain.ErrInvalidCoordinates):
		code = codes.InvalidArgument
	case errors.Is(err, domain.ErrRouteNotFound), errors.Is(err, domain.ErrFareNotFound):
		code = codes.NotFound
	case errors.Is(err, domain.ErrFareNotOwned):
		code = codes.PermissionDenied
	case errors.Is(err, domain.ErrRoutingUnavailable):
		code = codes.Unavailable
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
