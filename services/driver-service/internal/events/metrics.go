package events

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	matches = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flagdown_matches_total",
		Help: "Matching attempts by outcome: offered to a driver, or no drivers left.",
	}, []string{"outcome"})

	// Measured across services, so it includes clock skew between the trip
	// service's pod and this one; on one node that's nothing.
	matchLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "flagdown_match_latency_seconds",
		Help:    "Time from trip.event.created being published to the first offer being sent.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	})
)
