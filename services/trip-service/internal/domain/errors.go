package domain

import "errors"

// Errors the service layer returns so callers can tell failures apart with
// errors.Is. The gRPC handler maps each one to a status code.
var (
	ErrTripNotFound = errors.New("trip not found")
	ErrFareNotFound = errors.New("ride fare not found")
	ErrFareNotOwned = errors.New("ride fare belongs to another user")

	ErrInvalidCoordinates = errors.New("invalid coordinates")
	ErrRouteNotFound      = errors.New("no route between these points")
	ErrRoutingUnavailable = errors.New("routing service unavailable")
)
