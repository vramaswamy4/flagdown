package domain

import (
	"context"
	"errors"
	"math"
)

type Location struct {
	Latitude  float64
	Longitude float64
}

func (l Location) Valid() bool {
	return l.Latitude >= -90 && l.Latitude <= 90 && l.Longitude >= -180 && l.Longitude <= 180
}

// Driver is a driver who is online. Location is nil until their first report.
type Driver struct {
	ID             string
	Name           string
	ProfilePicture string
	CarPlate       string
	PackageSlug    string
	Location       *Location
}

// DriverIndex holds the drivers who are online. Positions don't arrive
// through it: they stream through Kafka and the location consumer into the
// same Redis index. The in-memory implementation serves tests and a single
// replica; the Redis one lets any replica match.
type DriverIndex interface {
	// Register adds a driver, replacing any earlier registration with that ID.
	Register(ctx context.Context, d *Driver) error
	// Unregister removes a driver. Removing one who isn't there is not an error.
	Unregister(ctx context.Context, driverID string) error
	// Nearest returns available drivers of the package within radiusMeters of
	// from, closest first, at most limit of them. Drivers who haven't reported
	// a location yet, or are claimed, are skipped.
	Nearest(ctx context.Context, packageSlug string, from Location, radiusMeters float64, limit int) ([]*Driver, error)
	// Claim takes an available driver for one trip offer. It reports false if
	// the driver is gone or already claimed. It's atomic, so when two trips race
	// for the same nearest driver, exactly one gets them.
	Claim(ctx context.Context, driverID string) (bool, error)
	// Release makes a claimed driver available again, after they decline or
	// let an offer time out.
	Release(ctx context.Context, driverID string) error
}

var (
	ErrDriverNotFound  = errors.New("driver not found")
	ErrInvalidDriverID = errors.New("driver ID is required")
	ErrInvalidPackage  = errors.New("unknown ride package")
	ErrInvalidLocation = errors.New("invalid location")
)

// The ride packages the web app offers (web/src/types.ts CarPackageSlug).
var packages = map[string]bool{"sedan": true, "suv": true, "van": true, "luxury": true}

func ValidPackage(slug string) bool { return packages[slug] }

const earthRadiusMeters = 6371000

// DistanceMeters is the great-circle (haversine) distance between two points.
func DistanceMeters(a, b Location) float64 {
	rad := func(deg float64) float64 { return deg * math.Pi / 180 }
	dLat := rad(b.Latitude - a.Latitude)
	dLon := rad(b.Longitude - a.Longitude)
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(rad(a.Latitude))*math.Cos(rad(b.Latitude))*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}
