package service

import (
	"context"
	"errors"
	"flagdown/services/trip-service/internal/domain"
	"flagdown/services/trip-service/internal/infrastructure/repository"
	pb "flagdown/shared/proto/trip"
	"testing"
	"time"
)

var (
	ctx = context.Background()
	ana = &pb.TripDriver{Id: "ana", Name: "Ana Torres", CarPlate: "7ABC123"}
	ben = &pb.TripDriver{Id: "ben", Name: "Ben Okafor", CarPlate: "8DEF456"}
)

// newLifecycle runs the real lifecycle against the in-memory repository, with
// a clock the test moves by hand.
func newLifecycle(t *testing.T) (*service, *fakePublisher, *time.Time, string) {
	t.Helper()
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	events := &fakePublisher{}
	svc := &service{repo: repository.NewInmemRepository(), events: events, now: func() time.Time { return now }}

	trip, err := svc.CreateTrip(ctx, sedanFare())
	if err != nil {
		t.Fatal(err)
	}
	return svc, events, &now, trip.ID.Hex()
}

func TestOfferAndAccept(t *testing.T) {
	svc, events, _, id := newLifecycle(t)

	if err := svc.RecordOffer(ctx, id, "ana"); err != nil {
		t.Fatal(err)
	}
	trip, err := svc.AcceptOffer(ctx, id, ana)
	if err != nil {
		t.Fatal(err)
	}

	if trip.Status != domain.StatusDriverAssigned || trip.Driver.GetName() != "Ana Torres" {
		t.Errorf("trip = %+v", trip)
	}
	if len(events.assigned) != 1 || events.assigned[0].Driver.GetCarPlate() != "7ABC123" {
		t.Errorf("driver_assigned events = %v, want one carrying Ana", events.assigned)
	}
}

func TestDeclineAsksForAnotherMatch(t *testing.T) {
	svc, events, _, id := newLifecycle(t)

	_ = svc.RecordOffer(ctx, id, "ana")
	if err := svc.DeclineOffer(ctx, id, "ana"); err != nil {
		t.Fatal(err)
	}
	if len(events.notInterested) != 1 {
		t.Fatalf("driver_not_interested events = %d, want 1", len(events.notInterested))
	}
	if got := events.notInterested[0].ToProto().GetDeclinedDriverIDs(); len(got) != 1 || got[0] != "ana" {
		t.Errorf("event carries declined %v, want [ana] so matching skips her", got)
	}

	// The next offer goes through as normal.
	_ = svc.RecordOffer(ctx, id, "ben")
	if _, err := svc.AcceptOffer(ctx, id, ben); err != nil {
		t.Fatal(err)
	}
}

// A redelivered accept (say the first announcement failed) finds the trip
// already assigned to this driver. It's announced again rather than ignored.
func TestRepeatedAcceptIsAnnouncedAgain(t *testing.T) {
	svc, events, _, id := newLifecycle(t)
	_ = svc.RecordOffer(ctx, id, "ana")

	if _, err := svc.AcceptOffer(ctx, id, ana); err != nil {
		t.Fatal(err)
	}
	trip, err := svc.AcceptOffer(ctx, id, ana)
	if err != nil {
		t.Fatalf("repeated accept: %v", err)
	}
	if trip.Driver.GetId() != "ana" || len(events.assigned) != 2 {
		t.Errorf("trip %+v, %d announcements; want ana and 2", trip, len(events.assigned))
	}

	// A different driver's accept is still stale.
	if _, err := svc.AcceptOffer(ctx, id, ben); !errors.Is(err, domain.ErrStaleTransition) {
		t.Errorf("accept from ben: got %v, want ErrStaleTransition", err)
	}
	if len(events.assigned) != 2 {
		t.Errorf("ben's accept was announced")
	}
}

// The case that idempotency exists for: the trip is saved as assigned, the
// announcement fails, the message is retried, and the rider is told.
func TestAcceptRecoversFromAFailedAnnouncement(t *testing.T) {
	svc, events, _, id := newLifecycle(t)
	_ = svc.RecordOffer(ctx, id, "ana")

	events.err = errors.New("broker unavailable")
	if _, err := svc.AcceptOffer(ctx, id, ana); err == nil {
		t.Fatal("want the publish error, so the message is retried")
	}

	events.err = nil
	if _, err := svc.AcceptOffer(ctx, id, ana); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(events.assigned) != 1 {
		t.Errorf("rider told %d times after the retry, want 1", len(events.assigned))
	}
}

func assignedToAna(t *testing.T) (*service, *fakePublisher, *time.Time, string) {
	t.Helper()
	svc, events, now, id := newLifecycle(t)
	_ = svc.RecordOffer(ctx, id, "ana")
	if _, err := svc.AcceptOffer(ctx, id, ana); err != nil {
		t.Fatal(err)
	}
	return svc, events, now, id
}

func TestPaymentCompletesTrip(t *testing.T) {
	svc, events, now, id := assignedToAna(t)

	trip, err := svc.CompletePayment(ctx, id, domain.PaymentModel{SessionID: "cs_1", AmountCents: 1606, Currency: "usd"})
	if err != nil {
		t.Fatal(err)
	}
	if trip.Status != domain.StatusCompleted || trip.Payment.SessionID != "cs_1" || !trip.Payment.PaidAt.Equal(*now) {
		t.Errorf("trip = %+v, payment %+v", trip, trip.Payment)
	}
	if len(events.completed) != 1 || events.completed[0].ToProto().GetStatus() != domain.StatusCompleted {
		t.Errorf("completed events = %v, want one", events.completed)
	}
}

// Stripe retries a webhook until it gets a 2xx, and RabbitMQ redelivers: the
// same payment can arrive twice. It's announced again; a different session
// for the same trip is not.
func TestRepeatedPaymentIsAnnouncedAgain(t *testing.T) {
	svc, events, _, id := assignedToAna(t)
	paid := domain.PaymentModel{SessionID: "cs_1", AmountCents: 1606, Currency: "usd"}

	if _, err := svc.CompletePayment(ctx, id, paid); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CompletePayment(ctx, id, paid); err != nil {
		t.Fatalf("repeated payment: %v", err)
	}
	if len(events.completed) != 2 {
		t.Errorf("%d announcements, want 2", len(events.completed))
	}
	if _, err := svc.CompletePayment(ctx, id, domain.PaymentModel{SessionID: "cs_other"}); !errors.Is(err, domain.ErrStaleTransition) {
		t.Errorf("other session: got %v, want ErrStaleTransition", err)
	}
}

func TestPaymentRecoversFromAFailedAnnouncement(t *testing.T) {
	svc, events, _, id := assignedToAna(t)
	paid := domain.PaymentModel{SessionID: "cs_1", AmountCents: 1606, Currency: "usd"}

	events.err = errors.New("broker unavailable")
	if _, err := svc.CompletePayment(ctx, id, paid); err == nil {
		t.Fatal("want the publish error, so the message is retried")
	}
	events.err = nil
	if _, err := svc.CompletePayment(ctx, id, paid); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(events.completed) != 1 {
		t.Errorf("rider told %d times after the retry, want 1", len(events.completed))
	}
}

func TestPaymentBeforeAssignmentIsStale(t *testing.T) {
	svc, events, _, id := newLifecycle(t)
	if _, err := svc.CompletePayment(ctx, id, domain.PaymentModel{SessionID: "cs_1"}); !errors.Is(err, domain.ErrStaleTransition) {
		t.Errorf("got %v, want ErrStaleTransition", err)
	}
	if len(events.completed) != 0 {
		t.Error("an unassigned trip was announced completed")
	}
}

func TestUnansweredOfferTimesOut(t *testing.T) {
	svc, events, now, id := newLifecycle(t)
	_ = svc.RecordOffer(ctx, id, "ana")

	*now = now.Add(10 * time.Second)
	svc.ExpireOffers(ctx, 15*time.Second)
	if len(events.notInterested) != 0 {
		t.Fatal("offer expired after 10 s with a 15 s timeout")
	}

	*now = now.Add(6 * time.Second)
	svc.ExpireOffers(ctx, 15*time.Second)
	if len(events.notInterested) != 1 {
		t.Fatalf("offer didn't expire after 16 s")
	}

	// Ana answering late changes nothing: the trip has moved on.
	if _, err := svc.AcceptOffer(ctx, id, ana); !errors.Is(err, domain.ErrStaleTransition) {
		t.Errorf("late accept: got %v, want ErrStaleTransition", err)
	}
}

func TestNoDriversFound(t *testing.T) {
	svc, _, _, id := newLifecycle(t)
	if err := svc.MarkNoDriversFound(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordOffer(ctx, id, "ana"); !errors.Is(err, domain.ErrStaleTransition) {
		t.Errorf("offer after no-drivers: got %v, want ErrStaleTransition", err)
	}
}

func TestUnknownTrip(t *testing.T) {
	svc, _, _, _ := newLifecycle(t)
	if err := svc.RecordOffer(ctx, "6aaf089ec163b544455344b9", "ana"); !errors.Is(err, domain.ErrTripNotFound) {
		t.Errorf("got %v, want ErrTripNotFound", err)
	}
}
