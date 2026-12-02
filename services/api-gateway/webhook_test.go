package main

import (
	"context"
	"encoding/json"
	"errors"
	"flagdown/shared/contracts"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stripe/stripe-go/v87"
)

const testWebhookSecret = "whsec_test_secret"

type failingBroker struct{}

func (failingBroker) Publish(context.Context, string, contracts.AmqpMessage) error {
	return errors.New("broker unavailable")
}

func stripeEventBody(eventType, paymentStatus, tripID string) string {
	return fmt.Sprintf(`{
  "id": "evt_1", "object": "event", "type": %q, "api_version": "2020-08-27",
  "data": {"object": {
    "id": "cs_test_1", "object": "checkout.session", "payment_status": %q,
    "amount_total": 1606, "currency": "usd",
    "metadata": {"tripID": %q, "riderID": "rider-1", "driverID": "driver-1"}
  }}
}`, eventType, paymentStatus, tripID)
}

// deliver posts body to the webhook signed with secret at time at, as Stripe would.
func deliver(t *testing.T, h *webhookHandlers, body, secret string, at time.Time) *httptest.ResponseRecorder {
	t.Helper()
	signed := stripe.GenerateTestSignedPayload(&stripe.UnsignedPayload{Payload: []byte(body), Secret: secret, Timestamp: at})
	req := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(body))
	req.Header.Set("Stripe-Signature", signed.Header)
	rec := httptest.NewRecorder()
	h.stripeEvent(rec, req)
	return rec
}

func TestWebhookPublishesPaidSession(t *testing.T) {
	broker := &fakeBroker{published: make(chan published, 1)}
	h := &webhookHandlers{secret: testWebhookSecret, broker: broker}

	rec := deliver(t, h, stripeEventBody("checkout.session.completed", "paid", "t1"), testWebhookSecret, time.Now())
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", rec.Code, rec.Body)
	}

	got := receive(t, broker.published, "payment.event.success")
	if got.key != contracts.PaymentEventSuccess || got.msg.OwnerID != "rider-1" {
		t.Errorf("published %s for %s, want %s for rider-1", got.key, got.msg.OwnerID, contracts.PaymentEventSuccess)
	}
	var data contracts.PaymentSuccessData
	if err := json.Unmarshal(got.msg.Data, &data); err != nil {
		t.Fatal(err)
	}
	want := contracts.PaymentSuccessData{TripID: "t1", SessionID: "cs_test_1", AmountCents: 1606, Currency: "usd"}
	if data != want {
		t.Errorf("payment = %+v, want %+v", data, want)
	}
}

// Anyone can POST to the endpoint; only Stripe knows the secret.
func TestWebhookRejectsBadSignatures(t *testing.T) {
	body := stripeEventBody("checkout.session.completed", "paid", "t1")
	cases := map[string]func(h *webhookHandlers) *httptest.ResponseRecorder{
		"wrong secret": func(h *webhookHandlers) *httptest.ResponseRecorder {
			return deliver(t, h, body, "whsec_attacker", time.Now())
		},
		// A captured delivery replayed later: the signature is genuine but old.
		"replayed": func(h *webhookHandlers) *httptest.ResponseRecorder {
			return deliver(t, h, body, testWebhookSecret, time.Now().Add(-time.Hour))
		},
		"no header": func(h *webhookHandlers) *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			h.stripeEvent(rec, httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(body)))
			return rec
		},
		"body changed after signing": func(h *webhookHandlers) *httptest.ResponseRecorder {
			signed := stripe.GenerateTestSignedPayload(&stripe.UnsignedPayload{Payload: []byte(body), Secret: testWebhookSecret, Timestamp: time.Now()})
			tampered := strings.Replace(body, "1606", "1", 1)
			req := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(tampered))
			req.Header.Set("Stripe-Signature", signed.Header)
			rec := httptest.NewRecorder()
			h.stripeEvent(rec, req)
			return rec
		},
	}
	for name, send := range cases {
		t.Run(name, func(t *testing.T) {
			broker := &fakeBroker{published: make(chan published, 1)}
			rec := send(&webhookHandlers{secret: testWebhookSecret, broker: broker})
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status %d, want 400", rec.Code)
			}
			if len(broker.published) != 0 {
				t.Error("an unverified event was published")
			}
		})
	}
}

// Events that don't pay for a trip are acknowledged, so Stripe stops sending
// them, and nothing is published.
func TestWebhookIgnoresOtherEvents(t *testing.T) {
	cases := map[string]string{
		"other type":       stripeEventBody("payment_intent.created", "paid", "t1"),
		"not paid yet":     stripeEventBody("checkout.session.completed", "unpaid", "t1"),
		"not our checkout": stripeEventBody("checkout.session.completed", "paid", ""),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			broker := &fakeBroker{published: make(chan published, 1)}
			rec := deliver(t, &webhookHandlers{secret: testWebhookSecret, broker: broker}, body, testWebhookSecret, time.Now())
			if rec.Code != http.StatusNoContent {
				t.Errorf("status %d, want 204", rec.Code)
			}
			if len(broker.published) != 0 {
				t.Error("published")
			}
		})
	}
}

// If the payment can't be handed on, Stripe must be told to try again.
func TestWebhookAsksForRedeliveryWhenPublishFails(t *testing.T) {
	h := &webhookHandlers{secret: testWebhookSecret, broker: failingBroker{}}
	rec := deliver(t, h, stripeEventBody("checkout.session.completed", "paid", "t1"), testWebhookSecret, time.Now())
	if rec.Code < 500 {
		t.Errorf("status %d, want a 5xx so Stripe retries", rec.Code)
	}
}

func TestWebhookOffWithoutSecret(t *testing.T) {
	broker := &fakeBroker{published: make(chan published, 1)}
	rec := deliver(t, &webhookHandlers{broker: broker}, stripeEventBody("checkout.session.completed", "paid", "t1"), "", time.Now())
	if rec.Code != http.StatusServiceUnavailable || len(broker.published) != 0 {
		t.Errorf("status %d with %d published, want 503 and none", rec.Code, len(broker.published))
	}
}
