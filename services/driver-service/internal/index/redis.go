package index

import (
	"context"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/shared/geo"
)

// Redis is the DriverIndex for production: the shared geo store, which the
// location consumer keeps current from the position stream. The service holds
// no fleet state, so any number of replicas can match against it.
type Redis struct {
	store *geo.Store
}

func NewRedis(store *geo.Store) *Redis {
	return &Redis{store: store}
}

func (r *Redis) Register(ctx context.Context, d *domain.Driver) error {
	return r.store.Register(ctx, geo.Identity{
		ID: d.ID, Name: d.Name, ProfilePicture: d.ProfilePicture, CarPlate: d.CarPlate, PackageSlug: d.PackageSlug,
	})
}

func (r *Redis) Unregister(ctx context.Context, driverID string) error {
	return r.store.Unregister(ctx, driverID)
}

func (r *Redis) Nearest(ctx context.Context, packageSlug string, from domain.Location, radiusMeters float64, limit int) ([]*domain.Driver, error) {
	found, err := r.store.Nearest(ctx, packageSlug, from.Latitude, from.Longitude, radiusMeters, limit)
	if err != nil {
		return nil, err
	}
	drivers := make([]*domain.Driver, len(found))
	for i, f := range found {
		drivers[i] = &domain.Driver{
			ID: f.ID, Name: f.Name, ProfilePicture: f.ProfilePicture, CarPlate: f.CarPlate, PackageSlug: f.PackageSlug,
			Location: &domain.Location{Latitude: f.Latitude, Longitude: f.Longitude},
		}
	}
	return drivers, nil
}

func (r *Redis) Claim(ctx context.Context, driverID string) (bool, error) {
	return r.store.Claim(ctx, driverID)
}

func (r *Redis) Release(ctx context.Context, driverID string) error {
	return r.store.Release(ctx, driverID)
}
