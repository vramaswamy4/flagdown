package repository

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestGetRideFareByIDMissing(t *testing.T) {
	repo := NewInmemRepository()

	_, err := repo.GetRideFareByID(context.Background(), primitive.NewObjectID().Hex())
	if !errors.Is(err, domain.ErrFareNotFound) {
		t.Fatalf("got %v, want ErrFareNotFound", err)
	}
}

func TestSaveThenGetRideFare(t *testing.T) {
	repo := NewInmemRepository()
	fare := &domain.RideFareModel{ID: primitive.NewObjectID(), UserID: "u1", PackageSlug: "sedan"}

	if err := repo.SaveRideFare(context.Background(), fare); err != nil {
		t.Fatal(err)
	}
	got, err := repo.GetRideFareByID(context.Background(), fare.ID.Hex())
	if err != nil {
		t.Fatal(err)
	}
	if got != fare {
		t.Fatalf("got %+v, want %+v", got, fare)
	}
}

// Concurrent previews and trip starts touch both maps at once. Run with -race:
// without the mutex this fails, or crashes with "concurrent map writes".
func TestConcurrentAccess(t *testing.T) {
	repo := NewInmemRepository()
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fare := &domain.RideFareModel{ID: primitive.NewObjectID(), UserID: "u1"}
			_ = repo.SaveRideFare(ctx, fare)
			_, _ = repo.GetRideFareByID(ctx, fare.ID.Hex())
			_, _ = repo.CreateTrip(ctx, &domain.TripModel{ID: primitive.NewObjectID(), RideFare: fare})
		}()
	}
	wg.Wait()

	if len(repo.rideFares) != 50 || len(repo.trips) != 50 {
		t.Fatalf("got %d fares and %d trips, want 50 of each", len(repo.rideFares), len(repo.trips))
	}
}
