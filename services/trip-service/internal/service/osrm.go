package service

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	tripTypes "flagdown/services/trip-service/pkg/types"
	"flagdown/shared/types"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	defaultOSRMURL     = "http://router.project-osrm.org"
	defaultOSRMTimeout = 5 * time.Second
	maxOSRMBody        = 10 << 20 // a cross-country route is well under this

	// OSRM snaps each point to the nearest road with no limit: a pin dropped in
	// the Pacific snaps to Hawaii, 500 km away. Further than this from any road
	// means there's no trip to price.
	maxSnapMeters = 1000
)

type osrmClient struct {
	baseURL string
	timeout time.Duration
	http    *http.Client
}

// GetRoute asks OSRM for a driving route. Failures come back as domain errors:
// ErrInvalidCoordinates, ErrRouteNotFound, ErrRoutingUnavailable, or the
// context's own error when the caller gave up or OSRM took too long.
func (s *service) GetRoute(ctx context.Context, pickup, destination *types.Coordinate) (*tripTypes.OsrmApiResponse, error) {
	if !validCoordinate(pickup) || !validCoordinate(destination) {
		return nil, domain.ErrInvalidCoordinates
	}

	// The public OSRM server is free and sometimes slow; don't let it hold the
	// rider's request open indefinitely.
	ctx, cancel := context.WithTimeout(ctx, s.osrm.timeout)
	defer cancel()

	// OSRM takes longitude first.
	url := fmt.Sprintf("%s/route/v1/driving/%f,%f;%f,%f?overview=full&geometries=geojson",
		s.osrm.baseURL,
		pickup.Longitude, pickup.Latitude,
		destination.Longitude, destination.Latitude,
	)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("build OSRM request: %w", err)
	}

	resp, err := s.osrm.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("OSRM request: %w", ctxErr)
		}
		return nil, fmt.Errorf("%w: %v", domain.ErrRoutingUnavailable, err)
	}
	defer resp.Body.Close()

	// OSRM puts an error code in the JSON body even on 4xx, so read the body
	// before judging the status.
	var route tripTypes.OsrmApiResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOSRMBody)).Decode(&route); err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("OSRM response: %w", ctx.Err())
		}
		return nil, fmt.Errorf("%w: HTTP %d with an unreadable body: %v",
			domain.ErrRoutingUnavailable, resp.StatusCode, err)
	}

	switch route.Code {
	case "Ok":
		if len(route.Routes) == 0 || route.Routes[0].Distance == 0 {
			return nil, domain.ErrRouteNotFound
		}
		for _, wp := range route.Waypoints {
			if wp.Distance > maxSnapMeters {
				return nil, fmt.Errorf("%w: nearest road is %.0f m away", domain.ErrRouteNotFound, wp.Distance)
			}
		}
		return &route, nil
	case "NoRoute", "NoSegment":
		return nil, domain.ErrRouteNotFound
	case "InvalidValue", "InvalidQuery", "InvalidUrl", "InvalidOptions":
		return nil, fmt.Errorf("%w: %s", domain.ErrInvalidCoordinates, route.Message)
	default:
		return nil, fmt.Errorf("%w: HTTP %d, code %q: %s",
			domain.ErrRoutingUnavailable, resp.StatusCode, route.Code, route.Message)
	}
}

func validCoordinate(c *types.Coordinate) bool {
	return c != nil &&
		c.Latitude >= -90 && c.Latitude <= 90 &&
		c.Longitude >= -180 && c.Longitude <= 180
}
