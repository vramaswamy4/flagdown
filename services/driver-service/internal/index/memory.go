// Package index holds DriverIndex implementations.
package index

import (
	"context"
	"flagdown/services/driver-service/internal/domain"
	"sort"
	"sync"
)

// Memory is a DriverIndex in a map. Every gRPC call runs on its own goroutine,
// so all access goes through mu, and every Driver it hands out is a copy: a
// caller holding a pointer into the map could read it while another goroutine
// writes it, outside the lock.
type Memory struct {
	mu      sync.RWMutex
	drivers map[string]*domain.Driver
	claimed map[string]bool
}

func NewMemory() *Memory {
	return &Memory{drivers: make(map[string]*domain.Driver), claimed: make(map[string]bool)}
}

// Register adds or replaces a driver. A reconnecting driver starts available.
func (m *Memory) Register(ctx context.Context, d *domain.Driver) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.drivers[d.ID] = clone(d)
	delete(m.claimed, d.ID)
	return nil
}

func (m *Memory) Unregister(ctx context.Context, driverID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.drivers, driverID)
	delete(m.claimed, driverID)
	return nil
}

func (m *Memory) Claim(ctx context.Context, driverID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, online := m.drivers[driverID]; !online || m.claimed[driverID] {
		return false, nil
	}
	m.claimed[driverID] = true
	return true, nil
}

func (m *Memory) Release(ctx context.Context, driverID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.claimed, driverID)
	return nil
}

func (m *Memory) UpdateLocation(ctx context.Context, driverID string, loc domain.Location) (*domain.Driver, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	d, ok := m.drivers[driverID]
	if !ok {
		return nil, domain.ErrDriverNotFound
	}
	d.Location = &loc
	return clone(d), nil
}

func (m *Memory) Nearest(ctx context.Context, packageSlug string, from domain.Location, radiusMeters float64, limit int) ([]*domain.Driver, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	type candidate struct {
		driver   *domain.Driver
		distance float64
	}
	var found []candidate
	for _, d := range m.drivers {
		if d.PackageSlug != packageSlug || d.Location == nil || m.claimed[d.ID] {
			continue
		}
		if dist := domain.DistanceMeters(from, *d.Location); dist <= radiusMeters {
			found = append(found, candidate{d, dist})
		}
	}

	sort.Slice(found, func(i, j int) bool { return found[i].distance < found[j].distance })
	if limit > 0 && len(found) > limit {
		found = found[:limit]
	}

	nearest := make([]*domain.Driver, len(found))
	for i, c := range found {
		nearest[i] = clone(c.driver)
	}
	return nearest, nil
}

func clone(d *domain.Driver) *domain.Driver {
	c := *d
	if d.Location != nil {
		loc := *d.Location
		c.Location = &loc
	}
	return &c
}
