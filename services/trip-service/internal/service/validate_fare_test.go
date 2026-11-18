package service

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type fakeRepo struct {
	fares map[string]*domain.RideFareModel
}

func (f *fakeRepo) CreateTrip(ctx context.Context, trip *domain.TripModel) (*domain.TripModel, error) {
	return trip, nil
}

func (f *fakeRepo) GetTrip(ctx context.Context, id string) (*domain.TripModel, error) {
	return nil, domain.ErrTripNotFound
}

func (f *fakeRepo) UpdateTrip(ctx context.Context, id string, change func(*domain.TripModel) error) (*domain.TripModel, error) {
	return nil, domain.ErrTripNotFound
}

func (f *fakeRepo) ExpiredOffers(ctx context.Context, cutoff time.Time) ([]*domain.TripModel, error) {
	return nil, nil
}

func (f *fakeRepo) SaveRideFare(ctx context.Context, fare *domain.RideFareModel) error {
	f.fares[fare.ID.Hex()] = fare
	return nil
}

func (f *fakeRepo) GetRideFareByID(ctx context.Context, id string) (*domain.RideFareModel, error) {
	fare, ok := f.fares[id]
	if !ok {
		return nil, domain.ErrFareNotFound
	}
	return fare, nil
}

func TestGetAndValidateFare(t *testing.T) {
	fare := &domain.RideFareModel{ID: primitive.NewObjectID(), UserID: "rider-1", PackageSlug: "sedan"}
	svc := &service{repo: &fakeRepo{fares: map[string]*domain.RideFareModel{fare.ID.Hex(): fare}}}

	tests := []struct {
		name    string
		fareID  string
		userID  string
		wantErr error
	}{
		{"the rider's own fare", fare.ID.Hex(), "rider-1", nil},
		{"a fare that was never quoted", primitive.NewObjectID().Hex(), "rider-1", domain.ErrFareNotFound},
		{"someone else's fare", fare.ID.Hex(), "rider-2", domain.ErrFareNotOwned},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.GetAndValidateFare(context.Background(), tt.fareID, tt.userID)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got error %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == nil && got != fare {
				t.Fatalf("got %+v, want the stored fare", got)
			}
		})
	}
}
