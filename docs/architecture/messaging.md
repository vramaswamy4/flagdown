# Messaging map

Everything below is declared in [`shared/messaging/topology.go`](../../shared/messaging/topology.go), and the routing keys live in [`shared/contracts/amqp.go`](../../shared/contracts/amqp.go). Every service declares the whole topology when it connects, because a topic exchange silently drops a message that no queue is bound to.

```mermaid
flowchart LR
  TRIP[trip-service] -->|trip.event.created<br>trip.event.driver_assigned<br>trip.event.driver_not_interested| X{{trip<br>topic exchange}}
  DRV[driver-service] -->|driver.cmd.trip_request<br>trip.event.no_drivers_found| X
  GW[api-gateway] -->|driver.cmd.trip_accept<br>driver.cmd.trip_decline| X

  X -->|trip.event.created<br>trip.event.driver_not_interested| Q1[(find_available_drivers)]
  X -->|driver.cmd.trip_request<br>driver.cmd.trip_accept<br>driver.cmd.trip_decline<br>trip.event.no_drivers_found| Q2[(driver_trip_response)]
  X -->|trip.event.created<br>trip.event.driver_assigned<br>trip.event.no_drivers_found<br>driver.cmd.trip_request| Q3[(one exclusive queue<br>per gateway replica)]

  Q1 --> DRV
  Q2 --> TRIP
  Q3 --> GW

  Q1 & Q2 -.->|rejected after retries| DLX{{trip.dlx<br>fanout}} --> DLQ[(trip.dead_letter)]
```

## Queues

| Queue | Consumer | Bound keys | Why |
|---|---|---|---|
| `find_available_drivers` | driver-service (replicas compete) | `trip.event.created`, `trip.event.driver_not_interested` | Match when a trip is created, and again when a driver declines or lets an offer time out. |
| `driver_trip_response` | trip-service | `driver.cmd.trip_request`, `driver.cmd.trip_accept`, `driver.cmd.trip_decline`, `trip.event.no_drivers_found` | The trip service records each offer, then the driver's answer to it. Offer and answer share one queue because RabbitMQ only orders messages within a queue, and the offer has to be processed first. |
| server-named, exclusive | each api-gateway replica | `trip.event.created`, `trip.event.driver_assigned`, `trip.event.no_drivers_found`, `driver.cmd.trip_request` | Sockets are spread across replicas, so every replica gets every message and delivers it only if the owner's socket is on that replica. |
| `trip.dead_letter` | nobody (inspected by hand) | everything `trip.dlx` receives | A message whose handler still fails after three in-process retries is parked here with RabbitMQ's `x-death` header, instead of being dropped or looping. |

## Rules every consumer follows

- Queues are durable and messages persistent. Consumers ack manually, after the work succeeds, with a prefetch of 1.
- A failing handler is retried three times with backoff (about two seconds), then nacked without requeue, which dead-letters it. A malformed message skips the retries. A shutdown mid-retry requeues instead.
- Every message is an `AmqpMessage{ownerId, data}`. The owner is the user the message concerns, so the gateway can find their socket without the publisher knowing sockets exist.
- Handlers are idempotent on trip ID: a transition checks the trip's current state and is saved with optimistic concurrency, so a redelivered message changes nothing.
- Each message carries `x-published-at-us` (used for the match-latency histogram) and W3C trace context, so a trace continues across the broker.

## Not on RabbitMQ

Driver positions go gateway → Kafka topic `driver.locations` (3 partitions, keyed by driver ID) → location-consumer → Redis. See the [README's pipeline section](../../README.md#driver-location-pipeline).

Payment events (`payment.event.*`) are defined in the contracts, but nothing publishes or consumes them yet. They arrive with the payment service.
