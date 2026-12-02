package main

import (
	"flagdown/shared/metrics"
	"flagdown/shared/tracing"
	"net/http"
)

func routes(trips *tripHandlers, sockets *wsHandlers, ops *opsHandlers, webhooks *webhookHandlers) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /trip/preview", trips.previewTrip)
	mux.HandleFunc("POST /trip/start", trips.startTrip)
	mux.HandleFunc("GET /ws/drivers", sockets.drivers)
	mux.HandleFunc("GET /ws/riders", sockets.riders)
	mux.HandleFunc("GET /ws/ops", ops.opsSocket)
	mux.HandleFunc("GET /ops/trips", ops.listTrips)
	mux.HandleFunc("GET /ops/trips/{id}/replay", ops.replayTrip)
	mux.HandleFunc("POST /webhooks/stripe", webhooks.stripeEvent)
	// For Kubernetes' probes: the process is up and serving HTTP.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("GET /metrics", metrics.Handler())
	return withCORS(tracing.HTTP(metrics.HTTP(mux)))
}

// withCORS lets the web app, served from another origin, call the gateway. It
// wraps the whole mux so a preflight OPTIONS request is answered before a
// method-specific route like "POST /trip/preview" can reject it with a 405.
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
