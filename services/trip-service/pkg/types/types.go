package types

import (
	pb "flagdown/shared/proto/trip"
)

// OsrmApiResponse is the part of OSRM's /route response the trip service uses.
// Code is "Ok" on success; on failure it names the problem ("NoRoute",
// "InvalidValue", ...) and Message explains it.
type OsrmApiResponse struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Routes    []OsrmRoute    `json:"routes"`
	Waypoints []OsrmWaypoint `json:"waypoints"`
}

// OsrmWaypoint is where OSRM moved an input point to reach the nearest road.
type OsrmWaypoint struct {
	Distance float64 `json:"distance"` // meters between the input point and the road
}

type OsrmRoute struct {
	Distance float64      `json:"distance"` // meters
	Duration float64      `json:"duration"` // seconds
	Geometry OsrmGeometry `json:"geometry"`
}

type OsrmGeometry struct {
	Coordinates [][]float64 `json:"coordinates"` // GeoJSON order: [longitude, latitude]
}

func (o *OsrmApiResponse) ToProto() *pb.Route {
	route := o.Routes[0]
	geometry := route.Geometry.Coordinates
	coordinates := make([]*pb.Coordinate, len(geometry))
	for i, coord := range geometry {
		coordinates[i] = &pb.Coordinate{
			Longitude: coord[0],
			Latitude:  coord[1],
		}
	}

	return &pb.Route{
		Geometry: []*pb.Geometry{
			{
				Coordinates: coordinates,
			},
		},
		Distance: route.Distance,
		Duration: route.Duration,
	}
}

// PricingConfig holds the rates added on top of each package's base fare, in
// cents. OSRM reports meters and seconds; the fare estimate converts first.
type PricingConfig struct {
	CentsPerKm     float64
	CentsPerMinute float64
}

func DefaultPricingConfig() *PricingConfig {
	return &PricingConfig{
		CentsPerKm:     150, // $1.50 per km
		CentsPerMinute: 25,  // $0.25 per minute
	}
}
