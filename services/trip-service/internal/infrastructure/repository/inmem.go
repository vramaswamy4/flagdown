package repository

import (
	"context"
	"flagdown/services/trip-service/internal/domain"
	"sync"
)

// inmemRepository keeps trips and fares in maps. gRPC serves every call on its
// own goroutine, so all access goes through mu.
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

func (r *inmemRepository) CreateTrip(ctx context.Context, trip *domain.TripModel) (*domain.TripModel, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.trips[trip.ID.Hex()] = trip
	return trip, nil
}

func (r *inmemRepository) SaveRideFare(ctx context.Context, f *domain.RideFareModel) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.rideFares[f.ID.Hex()] = f
	return nil
}
