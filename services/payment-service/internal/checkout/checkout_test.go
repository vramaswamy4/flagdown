package checkout

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	pb "flagdown/shared/proto/trip"
	"testing"
)

var ctx = context.Background()

type fakeSessions struct {
	calls []SessionRequest
	err   error
}

// Create mimics Stripe's idempotency key: the same trip gets the same session.
func (f *fakeSessions) Create(_ context.Context, req SessionRequest) (*Session, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.calls = append(f.calls, req)
	return &Session{ID: "cs_test_" + req.TripID, URL: "https://checkout.stripe.com/c/pay/cs_test_" + req.TripID}, nil
}

type published struct {
	key string
	msg contracts.AmqpMessage
}

type fakePublisher struct {
	sent []published
	err  error
}

func (f *fakePublisher) Publish(_ context.Context, key string, msg contracts.AmqpMessage) error {
	if f.err != nil {
		return f.err
	}
	f.sent = append(f.sent, published{key, msg})
	return nil
}

func assignedTrip() *pb.Trip {
	return &pb.Trip{
		Id:         "t1",
		UserID:     "rider-1",
		Status:     "driver_assigned",
		SelectFare: &pb.RideFare{PackageSlug: "sedan", TotalPriceInCents: 1234.4},
		Driver:     &pb.TripDriver{Id: "driver-1"},
	}
}

func assigned(t *testing.T, trip *pb.Trip) messaging.Message {
	t.Helper()
	data, err := json.Marshal(contracts.TripEventData{Trip: trip})
	if err != nil {
		t.Fatal(err)
	}
	return messaging.Message{
		RoutingKey:  contracts.TripEventDriverAssigned,
		AmqpMessage: contracts.AmqpMessage{OwnerID: trip.GetUserID(), Data: data},
	}
}

func TestHandleOpensSessionAndTellsRider(t *testing.T) {
	sessions, pub := &fakeSessions{}, &fakePublisher{}
	if err := NewHandler(sessions, pub).Handle(ctx, assigned(t, assignedTrip())); err != nil {
		t.Fatal(err)
	}

	want := SessionRequest{TripID: "t1", RiderID: "rider-1", DriverID: "driver-1", PackageSlug: "sedan", AmountCents: 1234, Currency: "usd"}
	if len(sessions.calls) != 1 || sessions.calls[0] != want {
		t.Fatalf("session requests = %+v, want [%+v]", sessions.calls, want)
	}

	if len(pub.sent) != 1 {
		t.Fatalf("published %d messages, want 1", len(pub.sent))
	}
	got := pub.sent[0]
	if got.key != contracts.PaymentEventSessionCreated || got.msg.OwnerID != "rider-1" {
		t.Errorf("published %s to %s, want %s to rider-1", got.key, got.msg.OwnerID, contracts.PaymentEventSessionCreated)
	}
	var data contracts.PaymentSessionData
	if err := json.Unmarshal(got.msg.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.TripID != "t1" || data.SessionID != "cs_test_t1" || data.URL == "" || data.AmountCents != 1234 || data.Currency != "usd" {
		t.Errorf("session data = %+v", data)
	}
}

// The trip service re-announces an assignment when a retry finds the trip
// already assigned; the rider gets the same link again, not a second charge.
func TestHandleRepeatGivesSameSession(t *testing.T) {
	sessions, pub := &fakeSessions{}, &fakePublisher{}
	h := NewHandler(sessions, pub)
	for range 2 {
		if err := h.Handle(ctx, assigned(t, assignedTrip())); err != nil {
			t.Fatal(err)
		}
	}
	var first, second contracts.PaymentSessionData
	_ = json.Unmarshal(pub.sent[0].msg.Data, &first)
	_ = json.Unmarshal(pub.sent[1].msg.Data, &second)
	if first.SessionID != second.SessionID {
		t.Errorf("sessions %s and %s, want the same", first.SessionID, second.SessionID)
	}
}

func TestHandleSkipsMalformed(t *testing.T) {
	noFare := assignedTrip()
	noFare.SelectFare = nil
	noRider := assignedTrip()
	noRider.UserID = ""

	cases := map[string]messaging.Message{
		"not json": {RoutingKey: contracts.TripEventDriverAssigned, AmqpMessage: contracts.AmqpMessage{Data: json.RawMessage(`"x"`)}},
		"no fare":  assigned(t, noFare),
		"no rider": assigned(t, noRider),
	}
	for name, msg := range cases {
		t.Run(name, func(t *testing.T) {
			sessions, pub := &fakeSessions{}, &fakePublisher{}
			if err := NewHandler(sessions, pub).Handle(ctx, msg); err != nil {
				t.Fatalf("Handle = %v, want nil (retrying can't fix it)", err)
			}
			if len(sessions.calls) != 0 || len(pub.sent) != 0 {
				t.Errorf("opened %d sessions and published %d messages, want none", len(sessions.calls), len(pub.sent))
			}
		})
	}
}

// A Stripe or broker failure is returned, so the message is retried and then
// dead-lettered rather than lost.
func TestHandleReturnsFailures(t *testing.T) {
	boom := errors.New("boom")
	if err := NewHandler(&fakeSessions{err: boom}, &fakePublisher{}).Handle(ctx, assigned(t, assignedTrip())); !errors.Is(err, boom) {
		t.Errorf("Stripe failure: Handle = %v, want %v", err, boom)
	}
	if err := NewHandler(&fakeSessions{}, &fakePublisher{err: boom}).Handle(ctx, assigned(t, assignedTrip())); !errors.Is(err, boom) {
		t.Errorf("publish failure: Handle = %v, want %v", err, boom)
	}
}
