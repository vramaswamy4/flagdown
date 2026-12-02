package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A browser sends a preflight before any cross-origin POST with a JSON
// content type. It has to succeed, with headers that allow the real request.
func TestPreflightIsAnswered(t *testing.T) {
	handler := routes(&tripHandlers{trip: &fakeTripClient{t: t}}, &wsHandlers{}, &opsHandlers{}, &webhookHandlers{})

	req := httptest.NewRequest(http.MethodOptions, "/trip/preview", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "content-type")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight status %d, want 204", rec.Code)
	}
	h := rec.Header()
	if h.Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("Allow-Origin = %q", h.Get("Access-Control-Allow-Origin"))
	}
	if !strings.Contains(h.Get("Access-Control-Allow-Methods"), "POST") {
		t.Errorf("Allow-Methods = %q, want it to include POST", h.Get("Access-Control-Allow-Methods"))
	}
	if !strings.Contains(h.Get("Access-Control-Allow-Headers"), "Content-Type") {
		t.Errorf("Allow-Headers = %q, want it to include Content-Type", h.Get("Access-Control-Allow-Headers"))
	}
}

func TestRealRequestsCarryCORSHeaders(t *testing.T) {
	handler := routes(&tripHandlers{trip: &fakeTripClient{t: t}}, &wsHandlers{}, &opsHandlers{}, &webhookHandlers{})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/trip/start", strings.NewReader(`{}`)))

	if rec.Code != http.StatusBadRequest { // reached the handler, which rejected the empty body
		t.Errorf("status %d, want 400 from the handler", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Error("response is missing Access-Control-Allow-Origin")
	}
}
