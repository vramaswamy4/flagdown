package repository

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	tripTypes "flagdown/services/trip-service/pkg/types"
	pb "flagdown/shared/proto/trip"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Every TripRepository must behave the same way. The in-memory one stands in
// for MongoDB in other tests, so it's held to the same contract.
func TestInmemContract(t *testing.T) {
	runContract(t, func(t *testing.T) domain.TripRepository { return NewInmemRepository() })
}

// Needs a MongoDB. CI runs one; locally `tilt up` port-forwards the cluster's:
//
//	MONGODB_URI=mongodb://localhost:27017 go test ./services/trip-service/...
func TestMongoContract(t *testing.T) {
	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		t.Skip("MONGODB_URI not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	runContract(t, func(t *testing.T) domain.TripRepository {
		// A database per test, dropped afterwards, so tests can't see each other.
		db := client.Database(fmt.Sprintf("flagdown_test_%d", time.Now().UnixNano()))
		t.Cleanup(func() { _ = db.Drop(context.Background()) })
		repo, err := NewMongoRepository(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		return repo
	})
}

func runContract(t *testing.T, newRepo func(*testing.T) domain.TripRepository) {
	ctx := context.Background()

	fare := func() *domain.RideFareModel {
		return &domain.RideFareModel{
			ID: primitive.NewObjectID(), UserID: "rider-1", PackageSlug: "sedan", TotalPriceInCents: 1606,
			Route: &tripTypes.OsrmApiResponse{Code: "Ok", Routes: []tripTypes.OsrmRoute{{
				Distance: 6714.2, Duration: 596.9,
				Geometry: tripTypes.OsrmGeometry{Coordinates: [][]float64{{-121.906727, 37.269994}, {-121.919573, 37.317907}}},
			}}},
		}
	}
	newTrip := func(t *testing.T, repo domain.TripRepository) string {
		t.Helper()
		trip := &domain.TripModel{ID: primitive.NewObjectID(), UserID: "rider-1", Status: domain.StatusPending, RideFare: fare()}
		if _, err := repo.CreateTrip(ctx, trip); err != nil {
			t.Fatal(err)
		}
		return trip.ID.Hex()
	}
	read := func(t *testing.T, repo domain.TripRepository, id string) *domain.TripModel {
		t.Helper()
		trip, err := repo.GetTrip(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return trip
	}

	t.Run("fares round-trip, route included", func(t *testing.T) {
		repo := newRepo(t)
		f := fare()
		if err := repo.SaveRideFare(ctx, f); err != nil {
			t.Fatal(err)
		}
		got, err := repo.GetRideFareByID(ctx, f.ID.Hex())
		if err != nil {
			t.Fatal(err)
		}
		if got.UserID != "rider-1" || got.TotalPriceInCents != 1606 || got.Route.Routes[0].Geometry.Coordinates[1][1] != 37.317907 {
			t.Errorf("got %+v", got)
		}
	})

	t.Run("missing or malformed fare ID", func(t *testing.T) {
		repo := newRepo(t)
		for _, id := range []string{primitive.NewObjectID().Hex(), "not-an-id"} {
			if _, err := repo.GetRideFareByID(ctx, id); !errors.Is(err, domain.ErrFareNotFound) {
				t.Errorf("%q: got %v, want ErrFareNotFound", id, err)
			}
		}
	})

	t.Run("a trip through its whole lifecycle", func(t *testing.T) {
		repo := newRepo(t)
		id := newTrip(t, repo)
		at := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

		steps := []func(*domain.TripModel) error{
			func(t *domain.TripModel) error { return t.RecordOffer("ana", at) },
			func(t *domain.TripModel) error { return t.Decline("ana") },
			func(t *domain.TripModel) error { return t.RecordOffer("ben", at) },
			func(t *domain.TripModel) error { return t.Accept(&pb.TripDriver{Id: "ben", Name: "Ben Okafor"}) },
			func(t *domain.TripModel) error {
				return t.Complete(domain.PaymentModel{SessionID: "cs_1", AmountCents: 1606, Currency: "usd", PaidAt: at})
			},
		}
		for i, step := range steps {
			if _, err := repo.UpdateTrip(ctx, id, step); err != nil {
				t.Fatalf("step %d: %v", i, err)
			}
		}

		got := read(t, repo, id)
		if got.Status != domain.StatusCompleted || got.Driver.GetName() != "Ben Okafor" ||
			len(got.DeclinedDriverIDs) != 1 || got.DeclinedDriverIDs[0] != "ana" || got.RideFare.PackageSlug != "sedan" {
			t.Errorf("stored trip = %+v", got)
		}
		if p := got.Payment; p == nil || p.SessionID != "cs_1" || p.AmountCents != 1606 || p.Currency != "usd" || !p.PaidAt.Equal(at) {
			t.Errorf("stored payment = %+v", got.Payment)
		}
	})

	t.Run("a failed change stores nothing", func(t *testing.T) {
		repo := newRepo(t)
		id := newTrip(t, repo)
		_, err := repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error {
			t.Status = "half-changed"
			return errors.New("validation failed")
		})
		if err == nil {
			t.Fatal("want the change's error back")
		}
		if got := read(t, repo, id); got.Status != domain.StatusPending {
			t.Errorf("status = %q", got.Status)
		}
	})

	t.Run("unknown or malformed trip ID", func(t *testing.T) {
		repo := newRepo(t)
		for _, id := range []string{primitive.NewObjectID().Hex(), "not-an-id"} {
			if _, err := repo.UpdateTrip(ctx, id, func(*domain.TripModel) error { return nil }); !errors.Is(err, domain.ErrTripNotFound) {
				t.Errorf("update %q: got %v, want ErrTripNotFound", id, err)
			}
			if _, err := repo.GetTrip(ctx, id); !errors.Is(err, domain.ErrTripNotFound) {
				t.Errorf("get %q: got %v, want ErrTripNotFound", id, err)
			}
		}
	})

	t.Run("expired offers", func(t *testing.T) {
		repo := newRepo(t)
		now := time.Now().UTC().Truncate(time.Millisecond)
		old, fresh, assigned := newTrip(t, repo), newTrip(t, repo), newTrip(t, repo)
		_, _ = repo.UpdateTrip(ctx, old, func(t *domain.TripModel) error { return t.RecordOffer("ana", now.Add(-30*time.Second)) })
		_, _ = repo.UpdateTrip(ctx, fresh, func(t *domain.TripModel) error { return t.RecordOffer("ben", now.Add(-5*time.Second)) })
		_, _ = repo.UpdateTrip(ctx, assigned, func(t *domain.TripModel) error { return t.RecordOffer("cy", now.Add(-30*time.Second)) })
		_, _ = repo.UpdateTrip(ctx, assigned, func(t *domain.TripModel) error { return t.Accept(&pb.TripDriver{Id: "cy"}) })

		expired, err := repo.ExpiredOffers(ctx, now.Add(-15*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if len(expired) != 1 || expired[0].ID.Hex() != old || expired[0].OfferedDriverID != "ana" {
			t.Errorf("expired = %+v, want only the 30-second-old open offer", expired)
		}
	})

	// The race the repository exists to settle: an accept and a timeout for
	// the same offer at once. Exactly one may win, every time.
	t.Run("concurrent changes: exactly one wins", func(t *testing.T) {
		repo := newRepo(t)
		for run := 0; run < 20; run++ {
			id := newTrip(t, repo)
			_, _ = repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error { return t.RecordOffer("ana", time.Now()) })

			var wg sync.WaitGroup
			errs := make([]error, 2)
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, errs[0] = repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error { return t.Accept(&pb.TripDriver{Id: "ana"}) })
			}()
			go func() {
				defer wg.Done()
				_, errs[1] = repo.UpdateTrip(ctx, id, func(t *domain.TripModel) error { return t.Decline("ana") })
			}()
			wg.Wait()

			if (errs[0] == nil) == (errs[1] == nil) {
				t.Fatalf("run %d: accept=%v decline=%v; want exactly one", run, errs[0], errs[1])
			}
			for _, err := range errs {
				if err != nil && !errors.Is(err, domain.ErrStaleTransition) {
					t.Fatalf("run %d: loser failed with %v, want ErrStaleTransition", run, err)
				}
			}
		}
	})
}
