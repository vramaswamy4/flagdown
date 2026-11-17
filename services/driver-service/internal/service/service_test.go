package service

import (
	"context"
	"errors"
	"flagdown/services/driver-service/internal/domain"
	"flagdown/services/driver-service/internal/index"
	"regexp"
	"testing"
)

var ctx = context.Background()

func TestRegisterValidates(t *testing.T) {
	svc := New(index.NewMemory())

	tests := []struct {
		name, id, pkg string
		want          error
	}{
		{"valid", "d1", "sedan", nil},
		{"no ID", "", "sedan", domain.ErrInvalidDriverID},
		{"unknown package", "d1", "helicopter", domain.ErrInvalidPackage},
		{"no package", "d1", "", domain.ErrInvalidPackage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := svc.Register(ctx, tt.id, tt.pkg); !errors.Is(err, tt.want) {
				t.Errorf("got %v, want %v", err, tt.want)
			}
		})
	}
}

func TestIdentityIsStableAcrossReconnects(t *testing.T) {
	svc := New(index.NewMemory())

	first, _ := svc.Register(ctx, "a3f1c2", "sedan")
	again, _ := svc.Register(ctx, "a3f1c2", "suv")
	other, _ := svc.Register(ctx, "77b0e9", "sedan")

	if first.Name != again.Name || first.CarPlate != again.CarPlate || first.ProfilePicture != again.ProfilePicture {
		t.Errorf("same ID, different identity: %+v vs %+v", first, again)
	}
	if again.PackageSlug != "suv" {
		t.Errorf("package = %q, want the one from the latest registration", again.PackageSlug)
	}
	if first.CarPlate == other.CarPlate {
		t.Errorf("two drivers share plate %s", first.CarPlate)
	}
	if !regexp.MustCompile(`^[1-9][A-HJ-NPR-Z]{3}\d{3}$`).MatchString(first.CarPlate) {
		t.Errorf("plate %q doesn't look like a California plate", first.CarPlate)
	}
}

func TestUpdateLocationValidates(t *testing.T) {
	svc := New(index.NewMemory())
	_, _ = svc.Register(ctx, "d1", "sedan")

	if _, err := svc.UpdateLocation(ctx, "d1", domain.Location{Latitude: -122.4, Longitude: 37.7}); !errors.Is(err, domain.ErrInvalidLocation) {
		t.Errorf("swapped coordinates: got %v, want ErrInvalidLocation", err)
	}
	if _, err := svc.UpdateLocation(ctx, "nobody", domain.Location{Latitude: 37.7, Longitude: -122.4}); !errors.Is(err, domain.ErrDriverNotFound) {
		t.Errorf("unknown driver: got %v, want ErrDriverNotFound", err)
	}
	d, err := svc.UpdateLocation(ctx, "d1", domain.Location{Latitude: 37.7, Longitude: -122.4})
	if err != nil || d.Location == nil || d.Location.Latitude != 37.7 {
		t.Errorf("valid update: got %+v, %v", d, err)
	}
}
