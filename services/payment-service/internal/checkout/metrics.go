package checkout

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var sessionsCreated = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "flagdown_checkout_sessions_total",
	Help: "Stripe Checkout sessions opened for assigned trips, by result (ok, error, malformed). A redelivery that returns an existing session counts again.",
}, []string{"result"})
