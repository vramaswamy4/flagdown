package main

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"io"
	"log"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stripe/stripe-go/v87"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var stripeWebhooks = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "flagdown_stripe_webhooks_total",
	Help: "Stripe webhook deliveries by event type and result (published, ignored, bad_signature, error).",
}, []string{"event_type", "result"})

// webhookHandlers receives Stripe's events. The webhook, not the browser
// coming back from Checkout, is what marks a trip paid: anyone can type a
// success URL, but only Stripe can sign an event with the endpoint's secret.
type webhookHandlers struct {
	// The endpoint's signing secret (whsec_...). Empty turns the endpoint off.
	secret string
	broker Publisher
}

// checkoutSession is the part of a Checkout session the webhook reads. It's
// decoded here rather than with stripe-go's type, so an event in an older API
// version than the library's still parses.
type checkoutSession struct {
	ID            string            `json:"id"`
	PaymentStatus string            `json:"payment_status"`
	AmountTotal   int64             `json:"amount_total"`
	Currency      string            `json:"currency"`
	Metadata      map[string]string `json:"metadata"`
}

// stripeEvent answers with a 2xx to everything it has handled or chosen to ignore,
// and an error status only when Stripe should try again later: it retries
// failed deliveries with backoff for up to three days.
func (h *webhookHandlers) stripeEvent(w http.ResponseWriter, r *http.Request) {
	if h.secret == "" {
		log.Print("stripe webhook: STRIPE_WEBHOOK_SECRET is not set; rejecting")
		writeError(w, http.StatusServiceUnavailable, "unavailable", "webhooks are not configured")
		return
	}
	payload, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBody))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "could not read the body")
		return
	}

	// Checks the HMAC over the timestamp and body, and that the timestamp is
	// recent, so a captured delivery can't be replayed later. The API version
	// check is skipped: only the fields in checkoutSession are read.
	event, err := stripe.ConstructEvent(payload, r.Header.Get("Stripe-Signature"), h.secret, stripe.WithIgnoreAPIVersionMismatch())
	if err != nil {
		stripeWebhooks.WithLabelValues("unknown", "bad_signature").Inc()
		log.Printf("stripe webhook: rejected: %v", err)
		writeError(w, http.StatusBadRequest, "bad_signature", "signature verification failed")
		return
	}
	eventType := string(event.Type)
	span := trace.SpanFromContext(r.Context())
	span.SetAttributes(attribute.String("stripe.event_type", eventType), attribute.String("stripe.event_id", event.ID))

	switch event.Type {
	// Card payments are paid by the time the session completes. Methods that
	// settle later (bank debits) arrive as async_payment_succeeded instead.
	case stripe.EventTypeCheckoutSessionCompleted, stripe.EventTypeCheckoutSessionAsyncPaymentSucceeded:
	default:
		stripeWebhooks.WithLabelValues(eventType, "ignored").Inc()
		w.WriteHeader(http.StatusNoContent)
		return
	}

	var session checkoutSession
	if err := json.Unmarshal(event.Data.Raw, &session); err != nil {
		stripeWebhooks.WithLabelValues(eventType, "ignored").Inc()
		log.Printf("stripe webhook %s: unreadable session: %v", event.ID, err)
		w.WriteHeader(http.StatusNoContent) // redelivering it won't help
		return
	}
	tripID, riderID := session.Metadata["tripID"], session.Metadata["riderID"]
	if session.PaymentStatus != "paid" || tripID == "" || riderID == "" {
		// Not paid yet, or a session Flagdown didn't create.
		stripeWebhooks.WithLabelValues(eventType, "ignored").Inc()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	span.SetAttributes(attribute.String("flagdown.trip_id", tripID))

	data, _ := json.Marshal(contracts.PaymentSuccessData{
		TripID: tripID, SessionID: session.ID, AmountCents: session.AmountTotal, Currency: session.Currency,
	})
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	if err := h.broker.Publish(ctx, contracts.PaymentEventSuccess, contracts.AmqpMessage{OwnerID: riderID, Data: data}); err != nil {
		// A 500 makes Stripe deliver it again, so the payment isn't lost.
		stripeWebhooks.WithLabelValues(eventType, "error").Inc()
		log.Printf("stripe webhook %s: publish payment for trip %s: %v", event.ID, tripID, err)
		status := http.StatusInternalServerError
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusServiceUnavailable
		}
		writeError(w, status, "publish_failed", "could not record the payment; retry")
		return
	}
	stripeWebhooks.WithLabelValues(eventType, "published").Inc()
	log.Printf("stripe webhook %s: trip %s paid (%d %s)", event.ID, tripID, session.AmountTotal, session.Currency)
	w.WriteHeader(http.StatusOK)
}
