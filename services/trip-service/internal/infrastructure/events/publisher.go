// Package events connects the trip service to the broker: it publishes the
// trip lifecycle's events and consumes the messages that drive it.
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
	return p.publish(ctx, contracts.TripEventCreated, trip)
}

func (p *Publisher) DriverAssigned(ctx context.Context, trip *domain.TripModel) error {
	return p.publish(ctx, contracts.TripEventDriverAssigned, trip)
}

func (p *Publisher) DriverNotInterested(ctx context.Context, trip *domain.TripModel) error {
	return p.publish(ctx, contracts.TripEventDriverNotInterested, trip)
}

func (p *Publisher) TripCompleted(ctx context.Context, trip *domain.TripModel) error {
	return p.publish(ctx, contracts.TripEventCompleted, trip)
}

// Every trip event is owned by the rider, so the gateway can find their socket.
func (p *Publisher) publish(ctx context.Context, key string, trip *domain.TripModel) error {
	data, err := json.Marshal(contracts.TripEventData{Trip: trip.ToProto()})
	if err != nil {
		return err
	}
	return p.broker.Publish(ctx, key, contracts.AmqpMessage{OwnerID: trip.UserID, Data: data})
}
