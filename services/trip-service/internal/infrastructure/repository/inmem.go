package repository

import (
	"context"
	"flagdown/services/trip-service/internal/domain"
	"slices"
	"sync"
	"time"
)

// inmemRepository keeps trips and fares in maps. gRPC calls, the broker
// consumer and the offer sweeper all run on their own goroutines, so all
// access goes through mu, and trips go in and out as copies: nobody outside
// holds a pointer into the map.
type inmemRepository struct {
	mu        sync.RWMutex
	trips     map[string]*domain.TripModel
	rideFares map[string]*domain.RideFareModel
}

func NewInmemRepository() *inmemRepository {
	return &inmemRepository{
		trips:     make(map[string]*domain.TripModel),
		rideFares: make(map[string]*domain.RideFareModel),
	}
}

func (r *inmemRepository) GetRideFareByID(ctx context.Context, id string) (*domain.RideFareModel, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	fare, ok := r.rideFares[id]
	if !ok {
		return nil, domain.ErrFareNotFound
	}
	return fare, nil
}

func (r *inmemRepository) SaveRideFare(ctx context.Context, f *domain.RideFareModel) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.rideFares[f.ID.Hex()] = f
	return nil
}

func (r *inmemRepository) CreateTrip(ctx context.Context, trip *domain.TripModel) (*domain.TripModel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.trips[trip.ID.Hex()] = cloneTrip(trip)
	return cloneTrip(trip), nil
}

func (r *inmemRepository) GetTrip(ctx context.Context, id string) (*domain.TripModel, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	t, ok := r.trips[id]
	if !ok {
		return nil, domain.ErrTripNotFound
	}
	return cloneTrip(t), nil
}

func (r *inmemRepository) UpdateTrip(ctx context.Context, id string, change func(*domain.TripModel) error) (*domain.TripModel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	stored, ok := r.trips[id]
	if !ok {
		return nil, domain.ErrTripNotFound
	}
	updated := cloneTrip(stored)
	if err := change(updated); err != nil {
		return nil, err
	}
	r.trips[id] = updated
	return cloneTrip(updated), nil
}

func (r *inmemRepository) ExpiredOffers(ctx context.Context, cutoff time.Time) ([]*domain.TripModel, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var expired []*domain.TripModel
	for _, t := range r.trips {
		if t.Status == domain.StatusOffered && t.OfferedAt.Before(cutoff) {
			expired = append(expired, cloneTrip(t))
		}
	}
	return expired, nil
}

// cloneTrip copies what a caller could mutate. The fare and driver are
// replaced, never modified in place, so they can be shared.
func cloneTrip(t *domain.TripModel) *domain.TripModel {
	c := *t
	c.DeclinedDriverIDs = slices.Clone(t.DeclinedDriverIDs)
	return &c
}
