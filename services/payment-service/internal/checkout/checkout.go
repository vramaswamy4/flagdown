// Package checkout opens a Stripe Checkout session for each trip that gets a
// driver, and tells the rider where to pay.
package checkout

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
	"fmt"
	"log"
	"math"
)

// Currency is what every fare is charged in. Fares are quoted in US cents.
const Currency = "usd"

// SessionRequest is everything Stripe needs to open a payment page for a trip.
type SessionRequest struct {
	TripID      string
	RiderID     string
	DriverID    string
	PackageSlug string
	AmountCents int64
	Currency    string
}

// Session is the payment page Stripe opened.
type Session struct {
	ID  string
	URL string
}

// Sessions creates Checkout sessions. The Stripe client implements it; tests
// use a fake.
type Sessions interface {
	// Create must be idempotent per trip: called twice for one trip, it returns
	// the same session, so a redelivered message can't charge a rider twice.
	Create(ctx context.Context, req SessionRequest) (*Session, error)
}

// Publisher sends a message to the broker.
type Publisher interface {
	Publish(ctx context.Context, routingKey string, msg contracts.AmqpMessage) error
}

// errMalformed marks a message no retry can fix.
var errMalformed = errors.New("malformed driver_assigned event")

type Handler struct {
	sessions  Sessions
	publisher Publisher
}

func NewHandler(sessions Sessions, publisher Publisher) *Handler {
	return &Handler{sessions: sessions, publisher: publisher}
}

// Handle turns one trip.event.driver_assigned into a Checkout session and a
// payment.event.session_created for the rider.
//
// The trip service may announce an assignment more than once (it re-announces
// when a retry finds the trip already assigned), and RabbitMQ delivers at least
// once. Sessions.Create returns the same session for the same trip, so a repeat
// only re-sends the rider the same link.
func (h *Handler) Handle(ctx context.Context, msg messaging.Message) error {
	req, err := sessionRequest(msg)
	if errors.Is(err, errMalformed) {
		// Retrying can't fix it, and dead-lettering it here would hide a bug in
		// the publisher behind three slow retries; log it and move on.
		log.Printf("%v", err)
		sessionsCreated.WithLabelValues("malformed").Inc()
		return nil
	}

	session, err := h.sessions.Create(ctx, req)
	if err != nil {
		sessionsCreated.WithLabelValues("error").Inc()
		return fmt.Errorf("create checkout session for trip %s: %w", req.TripID, err)
	}

	data, err := json.Marshal(contracts.PaymentSessionData{
		TripID:      req.TripID,
		SessionID:   session.ID,
		URL:         session.URL,
		AmountCents: req.AmountCents,
		Currency:    req.Currency,
	})
	if err != nil {
		return err
	}
	if err := h.publisher.Publish(ctx, contracts.PaymentEventSessionCreated, contracts.AmqpMessage{OwnerID: req.RiderID, Data: data}); err != nil {
		sessionsCreated.WithLabelValues("error").Inc()
		return fmt.Errorf("announce checkout session for trip %s: %w", req.TripID, err)
	}
	sessionsCreated.WithLabelValues("ok").Inc()
	log.Printf("trip %s: checkout session %s for %d %s", req.TripID, session.ID, req.AmountCents, req.Currency)
	return nil
}

// sessionRequest reads the trip from the event. The price comes from the fare
// the trip service stored when the rider picked it, never from the browser.
func sessionRequest(msg messaging.Message) (SessionRequest, error) {
	var event contracts.TripEventData
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		return SessionRequest{}, fmt.Errorf("%w: %v", errMalformed, err)
	}
	trip := event.Trip
	cents := math.Round(trip.GetSelectFare().GetTotalPriceInCents())
	switch {
	case trip.GetId() == "" || trip.GetUserID() == "":
		return SessionRequest{}, fmt.Errorf("%w: no trip or rider ID", errMalformed)
	case cents <= 0:
		return SessionRequest{}, fmt.Errorf("%w: trip %s has no fare", errMalformed, trip.GetId())
	}
	return SessionRequest{
		TripID:      trip.GetId(),
		RiderID:     trip.GetUserID(),
		DriverID:    trip.GetDriver().GetId(),
		PackageSlug: trip.GetSelectFare().GetPackageSlug(),
		AmountCents: int64(cents),
		Currency:    Currency,
	}, nil
}
