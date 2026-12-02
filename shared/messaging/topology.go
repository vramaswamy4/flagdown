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
	PaymentSessionsQueue      = "payment_sessions"
	TripPaymentsQueue         = "trip_payments"

	// DeadLetterExchange receives every message a work queue rejects for good,
	// and routes them all to DeadLetterQueue, where they wait to be inspected
	// instead of being lost or retried forever.
	DeadLetterExchange = "trip.dlx"
	DeadLetterQueue    = "trip.dead_letter"
)

// workQueues are durable queues that a service's replicas share, so each
// message is handled by exactly one of them. Every service declares all of
// them on connect: a topic exchange drops a message no queue is bound to, so
// declaring them only in the consumer would lose events published before it
// first started.
var workQueues = map[string][]string{
	// The driver service matches a trip when it's created, and again when a
	// driver declines or lets an offer time out.
	FindAvailableDriversQueue: {contracts.TripEventCreated, contracts.TripEventDriverNotInterested},
	// The trip service tracks each offer and the driver's answer to it, and a
	// search that ran out of drivers. Offer and answer share one queue, so the
	// offer is always processed first.
	DriverTripResponseQueue: {
		contracts.DriverCmdTripRequest, contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline,
		contracts.TripEventNoDriversFound,
	},
	// The payment service opens a Checkout session once a driver is assigned.
	PaymentSessionsQueue: {contracts.TripEventDriverAssigned},
	// The trip service completes a trip once Stripe reports it paid.
	TripPaymentsQueue: {contracts.PaymentEventSuccess},
}

func declareTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(TripExchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", TripExchange, err)
	}
	if err := declareDeadLetters(ch, DeadLetterExchange, DeadLetterQueue); err != nil {
		return err
	}
	for queue, keys := range workQueues {
		if err := declareWorkQueue(ch, queue, TripExchange, DeadLetterExchange, keys); err != nil {
			return err
		}
	}
	return nil
}

func declareDeadLetters(ch *amqp.Channel, exchange, queue string) error {
	if err := ch.ExchangeDeclare(exchange, amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", exchange, err)
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %s: %w", queue, err)
	}
	if err := ch.QueueBind(queue, "", exchange, false, nil); err != nil {
		return fmt.Errorf("bind %s to %s: %w", queue, exchange, err)
	}
	return nil
}

// declareWorkQueue declares a durable queue whose rejected messages go to
// deadLetters. RabbitMQ won't change an existing queue's arguments: declaring
// one with different arguments fails with PRECONDITION_FAILED, and the queue
// has to be deleted and declared again.
func declareWorkQueue(ch *amqp.Channel, queue, exchange, deadLetters string, keys []string) error {
	args := amqp.Table{"x-dead-letter-exchange": deadLetters}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare queue %s: %w", queue, err)
	}
	for _, key := range keys {
		if err := ch.QueueBind(queue, key, exchange, false, nil); err != nil {
			return fmt.Errorf("bind %s to %s: %w", queue, key, err)
		}
	}
	return nil
}
