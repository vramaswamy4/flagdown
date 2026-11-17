package repository

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	pb "flagdown/shared/proto/trip"
	"sync"
	"testing"
	"time"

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

// An accept and a timeout can arrive for the same offer at the same moment,
// on different goroutines. Exactly one may win; the other must see the result
// and fail, not overwrite it. Run with -race.
func TestUpdateTripIsAtomic(t *testing.T) {
	for run := 0; run < 100; run++ {
		repo := NewInmemRepository()
		ctx := context.Background()
		trip := &domain.TripModel{ID: primitive.NewObjectID(), Status: domain.StatusPending}
		_, _ = repo.CreateTrip(ctx, trip)
		id := trip.ID.Hex()
		_, _ = repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error { return t.RecordOffer("ana", time.Now()) })

		var wg sync.WaitGroup
		results := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, results[0] = repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error { return t.Accept(&pb.TripDriver{Id: "ana"}) })
		}()
		go func() {
			defer wg.Done()
			_, results[1] = repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error { return t.Decline("ana") })
		}()
		wg.Wait()

		if (results[0] == nil) == (results[1] == nil) {
			t.Fatalf("run %d: accept=%v decline=%v; want exactly one to succeed", run, results[0], results[1])
		}
		final, _ := repo.UpdateTrip(ctx, id, func(*domain.TripModel) error { return nil })
		if results[0] == nil && final.Status != domain.StatusDriverAssigned {
			t.Fatalf("run %d: accept won but status is %s", run, final.Status)
		}
		if results[1] == nil && (final.Status != domain.StatusPending || len(final.DeclinedDriverIDs) != 1) {
			t.Fatalf("run %d: decline won but trip is %+v", run, final)
		}
	}
}

// A failed change must leave the stored trip exactly as it was.
func TestFailedUpdateStoresNothing(t *testing.T) {
	repo := NewInmemRepository()
	ctx := context.Background()
	trip := &domain.TripModel{ID: primitive.NewObjectID(), Status: domain.StatusPending}
	_, _ = repo.CreateTrip(ctx, trip)

	_, err := repo.UpdateTrip(ctx, trip.ID.Hex(), func(t *domain.TripModel) error {
		t.Status = "half-changed"
		return errors.New("validation failed")
	})
	if err == nil {
		t.Fatal("want the change's error back")
	}
	got, _ := repo.UpdateTrip(ctx, trip.ID.Hex(), func(*domain.TripModel) error { return nil })
	if got.Status != domain.StatusPending {
		t.Errorf("status = %q; a failed change leaked into the store", got.Status)
	}
}
