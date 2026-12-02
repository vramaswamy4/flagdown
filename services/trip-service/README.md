# trip service

Owns the ride: route preview, fares, trip creation, offers and their timeouts, and driver assignment. It is the only service that writes a trip.

## Layout

```
services/trip-service/
├── cmd/main.go                  wiring: config, MongoDB or in-memory repository, gRPC server, consumers
├── internal/
│   ├── domain/                  TripModel and RideFare, the lifecycle as methods on TripModel, the
│   │                            TripRepository interface, typed errors
│   ├── service/                 business logic against those interfaces: preview and fares
│   │                            (OSRM), create, accept / decline, the offer-timeout sweep
│   ├── grpc/                    PreviewTrip and CreateTrip handlers; maps domain errors to codes
│   └── infrastructure/
│       ├── events/              RabbitMQ publisher and the driver_trip_response and trip_payments consumers
│       └── repository/          in-memory and MongoDB repositories, one contract test suite
└── pkg/types/                   OSRM response types
```

## Why it is split this way

- `domain` defines the interfaces it needs, and the outer packages satisfy them. `service` never imports MongoDB, RabbitMQ or gRPC, so it is tested with the in-memory repository and a fake publisher.
- `cmd/main.go` picks the repository: MongoDB when `MONGODB_URI` is set, in-memory otherwise. Both pass the same contract suite (`repository/contract_test.go`), so the in-memory one is a faithful stand-in in every other test.
- Trip updates go through `UpdateTrip(id, change)`, which applies a pure change function atomically. MongoDB does it with a `version` field and retries on conflict, which is what makes redelivered messages harmless.
