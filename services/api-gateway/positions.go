package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"
)

// PositionPublisher sends driver positions to the location stream.
type PositionPublisher interface {
	PublishPosition(ctx context.Context, p contracts.DriverPosition)
}

// kafkaPositions produces positions to driver.locations, keyed by driver ID so
// each driver's reports stay in order on one partition. Producing is
// asynchronous: a driver's socket shouldn't wait on the broker, and a lost
// position is replaced by the next one seconds later.
type kafkaPositions struct {
	cl *kgo.Client
}

func (k *kafkaPositions) PublishPosition(ctx context.Context, p contracts.DriverPosition) {
	value, err := json.Marshal(p)
	if err != nil {
		return
	}
	k.cl.Produce(ctx, &kgo.Record{Topic: contracts.DriverLocationsTopic, Key: []byte(p.DriverID), Value: value},
		func(r *kgo.Record, err error) {
			if err != nil {
				positionsProduced.WithLabelValues("error").Inc()
				log.Printf("driver %s: produce position: %v", p.DriverID, err)
				return
			}
			positionsProduced.WithLabelValues("ok").Inc()
		})
}
