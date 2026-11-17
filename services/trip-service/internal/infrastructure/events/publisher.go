// Package events publishes the trip service's domain events to RabbitMQ.
package events

import (
	"context"
	"encoding/json"
	"flagdown/services/trip-service/internal/domain"
	"flagdown/shared/contracts"
	"flagdown/shared/messaging"
)

type Publisher struct {
	broker *messaging.Broker
}

func NewPublisher(broker *messaging.Broker) *Publisher {
	return &Publisher{broker: broker}
}

func (p *Publisher) TripCreated(ctx context.Context, trip *domain.TripModel) error {
	data, err := json.Marshal(contracts.TripEventData{Trip: trip.ToProto()})
	if err != nil {
		return err
	}
	return p.broker.Publish(ctx, contracts.TripEventCreated, contracts.AmqpMessage{
		OwnerID: trip.UserID,
		Data:    data,
	})
}
