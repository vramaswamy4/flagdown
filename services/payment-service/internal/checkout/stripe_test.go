package checkout

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// The request Stripe receives: a fake API server checks what the client sends,
// without a network call or a key.
func TestStripeSessionsRequest(t *testing.T) {
	var form url.Values
	var idempotencyKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/checkout/sessions" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		_ = r.ParseForm()
		form = r.PostForm
		idempotencyKey = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id": "cs_test_1", "object": "checkout.session", "url": "https://checkout.stripe.com/c/pay/cs_test_1"}`))
	}))
	defer srv.Close()

	s := NewStripeSessions("sk_test_fake", "http://localhost:3000", srv.URL, srv.Client())
	got, err := s.Create(ctx, SessionRequest{TripID: "t1", RiderID: "rider-1", DriverID: "driver-1", PackageSlug: "sedan", AmountCents: 1234, Currency: "usd"})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "cs_test_1" || got.URL != "https://checkout.stripe.com/c/pay/cs_test_1" {
		t.Errorf("session = %+v", got)
	}

	if idempotencyKey != "checkout-session-t1" {
		t.Errorf("Idempotency-Key = %q, want checkout-session-t1", idempotencyKey)
	}
	want := map[string]string{
		"mode":                                   "payment",
		"client_reference_id":                    "t1",
		"line_items[0][quantity]":                "1",
		"line_items[0][price_data][currency]":    "usd",
		"line_items[0][price_data][unit_amount]": "1234",
		"metadata[tripID]":                       "t1",
		"metadata[riderID]":                      "rider-1",
		"success_url":                            "http://localhost:3000/?payment=success&tripID=t1",
		"cancel_url":                             "http://localhost:3000/?payment=cancelled&tripID=t1",
	}
	for k, v := range want {
		if form.Get(k) != v {
			t.Errorf("%s = %q, want %q", k, form.Get(k), v)
		}
	}
	// A retry must send identical parameters, or Stripe rejects the reused key.
	if form.Has("expires_at") {
		t.Error("expires_at sent; it would differ between retries")
	}
}
