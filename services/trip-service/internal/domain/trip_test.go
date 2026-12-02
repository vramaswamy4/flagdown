package domain

import (
	"errors"
	pb "flagdown/shared/proto/trip"
	"testing"
	"time"
)

var (
	ana = &pb.TripDriver{Id: "ana", Name: "Ana Torres"}
	ben = &pb.TripDriver{Id: "ben", Name: "Ben Okafor"}
	t0  = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
)

func offeredTo(driverID string) *TripModel {
	t := &TripModel{Status: StatusPending}
	_ = t.RecordOffer(driverID, t0)
	return t
}

func completed() *TripModel {
	t := offeredTo("ana")
	_ = t.Accept(ana)
	_ = t.Complete(PaymentModel{SessionID: "cs_1"})
	return t
}

func TestHappyPath(t *testing.T) {
	trip := &TripModel{Status: StatusPending}

	if err := trip.RecordOffer("ana", t0); err != nil {
		t.Fatal(err)
	}
	if trip.Status != StatusOffered || trip.OfferedDriverID != "ana" || !trip.OfferedAt.Equal(t0) {
		t.Fatalf("after offer: %+v", trip)
	}
	if err := trip.Accept(ana); err != nil {
		t.Fatal(err)
	}
	if trip.Status != StatusDriverAssigned || trip.Driver != ana {
		t.Fatalf("after accept: %+v", trip)
	}
	paid := PaymentModel{SessionID: "cs_1", AmountCents: 1606, Currency: "usd", PaidAt: t0}
	if err := trip.Complete(paid); err != nil {
		t.Fatal(err)
	}
	if trip.Status != StatusCompleted || trip.Payment == nil || *trip.Payment != paid {
		t.Fatalf("after payment: %+v", trip)
	}
}

func TestDeclineReturnsToPendingAndRemembersTheDriver(t *testing.T) {
	trip := offeredTo("ana")

	if err := trip.Decline("ana"); err != nil {
		t.Fatal(err)
	}
	if trip.Status != StatusPending || trip.OfferedDriverID != "" || !trip.OfferedAt.IsZero() {
		t.Errorf("after decline: %+v", trip)
	}
	if len(trip.DeclinedDriverIDs) != 1 || trip.DeclinedDriverIDs[0] != "ana" {
		t.Errorf("declined = %v, want [ana]", trip.DeclinedDriverIDs)
	}

	// The next offer works as before, and both declines are remembered.
	_ = trip.RecordOffer("ben", t0)
	_ = trip.Decline("ben")
	if len(trip.DeclinedDriverIDs) != 2 {
		t.Errorf("declined = %v, want [ana ben]", trip.DeclinedDriverIDs)
	}
}

// Every one of these can happen with at-least-once delivery, a slow driver, or
// a timeout racing an answer. None may change the trip.
func TestStaleTransitionsChangeNothing(t *testing.T) {
	assigned := offeredTo("ana")
	_ = assigned.Accept(ana)

	tests := []struct {
		name  string
		trip  *TripModel
		apply func(*TripModel) error
	}{
		{"accept from a driver who wasn't offered the trip", offeredTo("ana"), func(t *TripModel) error { return t.Accept(ben) }},
		{"decline from a driver who wasn't offered the trip", offeredTo("ana"), func(t *TripModel) error { return t.Decline("ben") }},
		{"accept with no offer outstanding", &TripModel{Status: StatusPending}, func(t *TripModel) error { return t.Accept(ana) }},
		{"duplicate accept", assigned, func(t *TripModel) error { return t.Accept(ana) }},
		{"decline after accepting", assigned, func(t *TripModel) error { return t.Decline("ana") }},
		{"second offer while one is outstanding", offeredTo("ana"), func(t *TripModel) error { return t.RecordOffer("ben", t0) }},
		{"offer after assignment", assigned, func(t *TripModel) error { return t.RecordOffer("ben", t0) }},
		{"no drivers found after assignment", assigned, func(t *TripModel) error { return t.MarkNoDriversFound() }},
		{"payment before a driver accepts", offeredTo("ana"), func(t *TripModel) error { return t.Complete(PaymentModel{SessionID: "cs_1"}) }},
		{"second payment", completed(), func(t *TripModel) error { return t.Complete(PaymentModel{SessionID: "cs_2"}) }},
		{"offer after payment", completed(), func(t *TripModel) error { return t.RecordOffer("ben", t0) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := *tt.trip
			if err := tt.apply(tt.trip); !errors.Is(err, ErrStaleTransition) {
				t.Fatalf("got %v, want ErrStaleTransition", err)
			}
			if tt.trip.Status != before.Status || tt.trip.OfferedDriverID != before.OfferedDriverID || tt.trip.Driver != before.Driver || tt.trip.Payment != before.Payment {
				t.Errorf("trip changed: %+v -> %+v", before, *tt.trip)
			}
		})
	}
}

func TestNoDriversFound(t *testing.T) {
	trip := &TripModel{Status: StatusPending, DeclinedDriverIDs: []string{"ana", "ben"}}
	if err := trip.MarkNoDriversFound(); err != nil || trip.Status != StatusNoDriversFound {
		t.Fatalf("got %v, status %s", err, trip.Status)
	}
}
