package service

import (
	"context"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/shared/util"
	"fmt"
	"hash/fnv"
)

type Service struct {
	index domain.DriverIndex
}

func New(index domain.DriverIndex) *Service {
	return &Service{index: index}
}

// Register brings a driver online for a ride package. Registering an ID that's
// already online replaces it, which is what a reconnecting driver needs.
func (s *Service) Register(ctx context.Context, driverID, packageSlug string) (*domain.Driver, error) {
	if driverID == "" {
		return nil, domain.ErrInvalidDriverID
	}
	if !domain.ValidPackage(packageSlug) {
		return nil, fmt.Errorf("%w: %q", domain.ErrInvalidPackage, packageSlug)
	}

	d := newDriver(driverID, packageSlug)
	if err := s.index.Register(ctx, d); err != nil {
		return nil, fmt.Errorf("register driver %s: %w", driverID, err)
	}
	return d, nil
}

func (s *Service) Unregister(ctx context.Context, driverID string) error {
	if driverID == "" {
		return domain.ErrInvalidDriverID
	}
	if err := s.index.Unregister(ctx, driverID); err != nil {
		return fmt.Errorf("unregister driver %s: %w", driverID, err)
	}
	return nil
}

func (s *Service) UpdateLocation(ctx context.Context, driverID string, loc domain.Location) (*domain.Driver, error) {
	if driverID == "" {
		return nil, domain.ErrInvalidDriverID
	}
	if !loc.Valid() {
		return nil, domain.ErrInvalidLocation
	}
	return s.index.UpdateLocation(ctx, driverID, loc)
}

// The web app and the simulator connect with random IDs, so the name, avatar
// and plate are derived from the ID: stable across reconnects, and varied
// across a fleet without storing anything.
var names = []string{
	"Ana Torres", "Ben Okafor", "Chen Wei", "Diya Rao", "Eli Navarro", "Fatima Khan",
	"Gabe Silva", "Hana Sato", "Ivan Petrov", "Jada Brooks", "Kofi Mensah", "Lena Fischer",
	"Mateo Ruiz", "Nia Adeyemi", "Omar Haddad", "Priya Nair",
}

const plateLetters = "ABCDEFGHJKLMNPRSTUVWXYZ" // no I, O or Q, as on California plates

func newDriver(id, packageSlug string) *domain.Driver {
	h := fnv.New64a()
	h.Write([]byte(id))
	n := h.Sum64()

	plate := fmt.Sprintf("%d%c%c%c%03d",
		1+n%9,
		plateLetters[(n>>8)%uint64(len(plateLetters))],
		plateLetters[(n>>16)%uint64(len(plateLetters))],
		plateLetters[(n>>24)%uint64(len(plateLetters))],
		(n>>32)%1000,
	)

	return &domain.Driver{
		ID:             id,
		Name:           names[n%uint64(len(names))],
		ProfilePicture: util.GetRandomAvatar(int((n >> 40) % 10)), // the lego set has 0-9
		CarPlate:       plate,
		PackageSlug:    packageSlug,
	}
}
