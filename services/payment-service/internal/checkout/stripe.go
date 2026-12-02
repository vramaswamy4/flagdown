package checkout

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/stripe/stripe-go/v87"
)

// StripeSessions opens Checkout sessions with Stripe's API.
type StripeSessions struct {
	client *stripe.Client
	// The web app's address: Checkout sends the rider back to it.
	webURL string
}

// NewStripeSessions uses httpClient for every call, so the caller can add
// tracing. apiURL overrides Stripe's address, for tests; leave it empty.
func NewStripeSessions(secretKey, webURL, apiURL string, httpClient *http.Client) *StripeSessions {
	cfg := &stripe.BackendConfig{HTTPClient: httpClient}
	if apiURL != "" {
		cfg.URL = stripe.String(apiURL)
	}
	return &StripeSessions{
		client: stripe.NewClient(secretKey, stripe.WithBackends(stripe.NewBackendsWithConfig(cfg))),
		webURL: webURL,
	}
}

// Create opens a hosted payment page for the trip's fare. Card details go to
// Stripe, never through Flagdown.
//
// The idempotency key is the trip ID, so Stripe returns the session it already
// made for a trip instead of a second one. That only holds while every
// parameter is the same each time, which is why there's no expires_at (it
// would be "now + 30 minutes", different on every retry): sessions keep
// Stripe's default 24 hours.
func (s *StripeSessions) Create(ctx context.Context, req SessionRequest) (*Session, error) {
	back := func(outcome string) string {
		q := url.Values{"payment": {outcome}, "tripID": {req.TripID}}
		return s.webURL + "/?" + q.Encode()
	}
	params := &stripe.CheckoutSessionCreateParams{
		Mode:              stripe.String(string(stripe.CheckoutSessionModePayment)),
		ClientReferenceID: stripe.String(req.TripID),
		SuccessURL:        stripe.String(back("success")),
		CancelURL:         stripe.String(back("cancelled")),
		LineItems: []*stripe.CheckoutSessionCreateLineItemParams{{
			Quantity: stripe.Int64(1),
			PriceData: &stripe.CheckoutSessionCreateLineItemPriceDataParams{
				Currency:   stripe.String(req.Currency),
				UnitAmount: stripe.Int64(req.AmountCents),
				ProductData: &stripe.CheckoutSessionCreateLineItemPriceDataProductDataParams{
					Name: stripe.String(fmt.Sprintf("Flagdown ride (%s)", req.PackageSlug)),
				},
			},
		}},
		// The webhook reads these to find the trip and the rider to tell.
		Metadata: map[string]string{"tripID": req.TripID, "riderID": req.RiderID, "driverID": req.DriverID},
	}
	params.SetIdempotencyKey("checkout-session-" + req.TripID)

	cs, err := s.client.V1CheckoutSessions.Create(ctx, params)
	if err != nil {
		return nil, err
	}
	return &Session{ID: cs.ID, URL: cs.URL}, nil
}
