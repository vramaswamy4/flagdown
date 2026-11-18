package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	openSockets = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "flagdown_websockets_open",
		Help: "WebSocket connections open on this gateway, by role (rider, driver).",
	}, []string{"role"})

	positionsProduced = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "flagdown_positions_produced_total",
		Help: "Driver positions produced to Kafka, by result (ok, error).",
	}, []string{"result"})
)
