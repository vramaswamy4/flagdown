package service

import (
	tripTypes "flagdown/services/trip-service/pkg/types"
	"testing"

	"flagdown/services/trip-service/internal/domain"
)

// routeOf builds a one-route OSRM response; OSRM reports meters and seconds.
func routeOf(meters, seconds float64) *tripTypes.OsrmApiResponse {
	return &tripTypes.OsrmApiResponse{
		Routes: []tripTypes.OsrmRoute{{Distance: meters, Duration: seconds}},
	}
}

func TestEstimateFareRoute(t *testing.T) {
	tests := []struct {
		name      string
		baseCents float64
		meters    float64
		seconds   float64
		want      float64
	}{
		// 350 + 6.7142 km × 150 + 9.948 min × 25 = 1605.84 → 1606
		{"sedan across San Jose", 350, 6714.2, 596.9, 1606},
		{"zero-length trip costs the base fare", 350, 0, 0, 350},
		// 1000 + 1 km × 150 + 1 min × 25
		{"luxury, one km, one minute", 1000, 1000, 60, 1175},
		// 200 + 0.0004 km × 150 + 0.0083 min × 25 = 200.27 → 200
		{"rounds to whole cents", 200, 0.4, 0.5, 200},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := &domain.RideFareModel{PackageSlug: "x", TotalPriceInCents: tt.baseCents}
			got := estimateFareRoute(base, routeOf(tt.meters, tt.seconds))
			if got.TotalPriceInCents != tt.want {
				t.Errorf("got %v cents, want %v", got.TotalPriceInCents, tt.want)
			}
			if got.PackageSlug != "x" {
				t.Errorf("package slug %q not carried through", got.PackageSlug)
			}
		})
	}
}

func TestEstimatePackagesPriceWithRoute(t *testing.T) {
	svc := &service{}
	fares := svc.EstimatePackagesPriceWithRoute(routeOf(6714.2, 596.9))

	// Every package pays the same distance and time charge on top of its base.
	wantCents := map[string]float64{"suv": 1456, "sedan": 1606, "van": 1606, "luxury": 2256}
	if len(fares) != len(wantCents) {
		t.Fatalf("got %d fares, want %d", len(fares), len(wantCents))
	}
	for _, f := range fares {
		want, ok := wantCents[f.PackageSlug]
		if !ok {
			t.Errorf("unexpected package %q", f.PackageSlug)
			continue
		}
		if f.TotalPriceInCents != want {
			t.Errorf("%s: got %v cents, want %v", f.PackageSlug, f.TotalPriceInCents, want)
		}
	}
}
