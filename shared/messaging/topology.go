package messaging

import (
	"flagdown/shared/contracts"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TripExchange is the one topic exchange. Routing keys are
// <service>.<event|cmd>.<name>, from shared/contracts.
const TripExchange = "trip"

const (
	FindAvailableDriversQueue = "find_available_drivers"
	DriverTripResponseQueue   = "driver_trip_response"
)

// workQueues are durable queues that a service's replicas share, so each
// message is handled by exactly one of them. Every service declares all of
// them on connect: a topic exchange drops a message no queue is bound to, so
// declaring them only in the consumer would lose events published before it
// first started.
var workQueues = map[string][]string{
	FindAvailableDriversQueue: {contracts.TripEventCreated},
	DriverTripResponseQueue:   {contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline},
}

func declareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(TripExchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", TripExchange, err)
	}
	for queue, keys := range workQueues {
		if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare queue %s: %w", queue, err)
		}
		for _, key := range keys {
			if err := ch.QueueBind(queue, key, TripExchange, false, nil); err != nil {
				return fmt.Errorf("bind %s to %s: %w", queue, key, err)
			}
		}
	}
	return nil
}
