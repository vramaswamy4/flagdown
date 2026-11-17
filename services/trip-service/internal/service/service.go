package service

import (
	"context"
	"flagdown/services/trip-service/internal/domain"
	tripTypes "flagdown/services/trip-service/pkg/types"
	"flagdown/shared/env"
	"flagdown/shared/proto/trip"
	"fmt"
	"math"
	"net/http"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type service struct {
	repo domain.TripRepository
	osrm osrmClient
}

func NewService(repo domain.TripRepository) *service {
	return &service{
		repo: repo,
		osrm: osrmClient{
			baseURL: env.GetString("OSRM_URL", defaultOSRMURL),
			timeout: defaultOSRMTimeout,
			http:    &http.Client{},
		},
	}
}

func (s *service) CreateTrip(ctx context.Context, fare *domain.RideFareModel) (*domain.TripModel, error) {
	t := &domain.TripModel{
		ID:       primitive.NewObjectID(),
		UserID:   fare.UserID,
		Status:   "pending",
		RideFare: fare,
		Driver:   &trip.TripDriver{},
	}
	return s.repo.CreateTrip(ctx, t)
}

func (s *service) EstimatePackagesPriceWithRoute(route *tripTypes.OsrmApiResponse) []*domain.RideFareModel {
	baseFares := getBaseFares()

	estimatedFares := make([]*domain.RideFareModel, len(baseFares))

	for i, f := range baseFares {
		estimatedFares[i] = estimateFareRoute(f, route)
	}

	return estimatedFares
}

func (s *service) GenerateTripFares(ctx context.Context, rideFares []*domain.RideFareModel, userID string, route *tripTypes.OsrmApiResponse) ([]*domain.RideFareModel, error) {
	fares := make([]*domain.RideFareModel, len(rideFares))

	for i, f := range rideFares {
		id := primitive.NewObjectID()

		fare := &domain.RideFareModel{
			UserID:            userID,
			ID:                id,
			TotalPriceInCents: f.TotalPriceInCents,
			PackageSlug:       f.PackageSlug,
			Route:             route,
		}

		if err := s.repo.SaveRideFare(ctx, fare); err != nil {
			return nil, fmt.Errorf("save ride fare: %w", err)
		}
		fares[i] = fare
	}

	return fares, nil
}

// GetAndValidateFare returns the fare a rider picked, if it exists and was
// quoted to that rider: ErrFareNotFound or ErrFareNotOwned otherwise.
func (s *service) GetAndValidateFare(ctx context.Context, fareID, userID string) (*domain.RideFareModel, error) {
	fare, err := s.repo.GetRideFareByID(ctx, fareID)
	if err != nil {
		return nil, fmt.Errorf("get ride fare %s: %w", fareID, err)
	}
	if fare == nil {
		return nil, domain.ErrFareNotFound
	}
	if fare.UserID != userID {
		return nil, domain.ErrFareNotOwned
	}
	return fare, nil
}

// estimateFareRoute prices one package for a route: the package's base fare
// plus distance and time charges, rounded to whole cents.
func estimateFareRoute(f *domain.RideFareModel, route *tripTypes.OsrmApiResponse) *domain.RideFareModel {
	pricing := tripTypes.DefaultPricingConfig()
	distanceKm := route.Routes[0].Distance / 1000 // OSRM: meters
	durationMin := route.Routes[0].Duration / 60  // OSRM: seconds

	total := f.TotalPriceInCents + distanceKm*pricing.CentsPerKm + durationMin*pricing.CentsPerMinute

	return &domain.RideFareModel{
		TotalPriceInCents: math.Round(total),
		PackageSlug:       f.PackageSlug,
	}
}

func getBaseFares() []*domain.RideFareModel {
	return []*domain.RideFareModel{
		{
			PackageSlug:       "suv",
			TotalPriceInCents: 200,
		},
		{
			PackageSlug:       "sedan",
			TotalPriceInCents: 350,
		},
		{
			PackageSlug:       "van",
			TotalPriceInCents: 350,
		},
		{
			PackageSlug:       "luxury",
			TotalPriceInCents: 1000,
		},
	}
}
