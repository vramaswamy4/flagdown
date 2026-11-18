package repository

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// ErrConcurrentUpdate means a trip kept changing under UpdateTrip for every
// retry. With a handful of messages per trip it shouldn't happen.
var ErrConcurrentUpdate = errors.New("trip changed concurrently on every attempt")

const updateAttempts = 5

type mongoRepository struct {
	trips *mongo.Collection
	fares *mongo.Collection
}

// tripDocument is a trip as stored: the trip plus a version number. Every
// write bumps the version and only applies if it hasn't moved since the read.
type tripDocument struct {
	domain.TripModel `bson:",inline"`
	Version          int64 `bson:"version"`
}

func NewMongoRepository(ctx context.Context, db *mongo.Database) (*mongoRepository, error) {
	r := &mongoRepository{trips: db.Collection("trips"), fares: db.Collection("ride_fares")}

	// The offer sweeper runs every two seconds and asks for exactly this.
	_, err := r.trips.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "offeredAt", Value: 1}},
	})
	if err != nil {
		return nil, fmt.Errorf("create trips index: %w", err)
	}
	return r, nil
}

func (r *mongoRepository) SaveRideFare(ctx context.Context, f *domain.RideFareModel) error {
	if _, err := r.fares.InsertOne(ctx, f); err != nil {
		return fmt.Errorf("insert ride fare: %w", err)
	}
	return nil
}

func (r *mongoRepository) GetRideFareByID(ctx context.Context, id string) (*domain.RideFareModel, error) {
	oid, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, domain.ErrFareNotFound // not an ID we could have issued
	}

	var fare domain.RideFareModel
	err = r.fares.FindOne(ctx, bson.M{"_id": oid}).Decode(&fare)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, domain.ErrFareNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("find ride fare: %w", err)
	}
	return &fare, nil
}

func (r *mongoRepository) CreateTrip(ctx context.Context, trip *domain.TripModel) (*domain.TripModel, error) {
	if _, err := r.trips.InsertOne(ctx, tripDocument{TripModel: *trip, Version: 1}); err != nil {
		return nil, fmt.Errorf("insert trip: %w", err)
	}
	return cloneTrip(trip), nil
}

func (r *mongoRepository) GetTrip(ctx context.Context, id string) (*domain.TripModel, error) {
	oid, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, domain.ErrTripNotFound
	}
	var doc tripDocument
	err = r.trips.FindOne(ctx, bson.M{"_id": oid}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, domain.ErrTripNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("find trip: %w", err)
	}
	return &doc.TripModel, nil
}

// UpdateTrip reads the trip, applies change, and writes it back only if no
// one else wrote in between (the version still matches). If someone did, it
// re-reads and re-applies: change is a function of the trip's state, so
// running it again on the newer state is correct, and may now refuse.
func (r *mongoRepository) UpdateTrip(ctx context.Context, id string, change func(*domain.TripModel) error) (*domain.TripModel, error) {
	oid, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, domain.ErrTripNotFound
	}

	for attempt := 0; attempt < updateAttempts; attempt++ {
		var doc tripDocument
		err := r.trips.FindOne(ctx, bson.M{"_id": oid}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, domain.ErrTripNotFound
		}
		if err != nil {
			return nil, fmt.Errorf("find trip: %w", err)
		}

		trip := doc.TripModel
		if err := change(&trip); err != nil {
			return nil, err
		}

		res, err := r.trips.ReplaceOne(ctx,
			bson.M{"_id": oid, "version": doc.Version},
			tripDocument{TripModel: trip, Version: doc.Version + 1},
		)
		if err != nil {
			return nil, fmt.Errorf("update trip: %w", err)
		}
		if res.MatchedCount == 1 {
			return &trip, nil
		}
		// Another writer got there first; go round with their version.
	}
	return nil, ErrConcurrentUpdate
}

func (r *mongoRepository) ExpiredOffers(ctx context.Context, cutoff time.Time) ([]*domain.TripModel, error) {
	cur, err := r.trips.Find(ctx, bson.M{"status": domain.StatusOffered, "offeredAt": bson.M{"$lt": cutoff}})
	if err != nil {
		return nil, fmt.Errorf("find expired offers: %w", err)
	}
	var docs []tripDocument
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("read expired offers: %w", err)
	}
	trips := make([]*domain.TripModel, len(docs))
	for i := range docs {
		trips[i] = &docs[i].TripModel
	}
	return trips, nil
}
