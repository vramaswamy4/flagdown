# Flagdown

[![ci](https://github.com/vramaswamy4/flagdown/actions/workflows/ci.yml/badge.svg)](https://github.com/vramaswamy4/flagdown/actions/workflows/ci.yml)

A full-stack ride-sharing app: Go microservices on Kubernetes behind a Next.js web app for riders, drivers and operations. Riders preview a route and request a trip, the system finds the nearest available driver, and the driver accepts over a WebSocket, and the rider pays through Stripe Checkout. Services talk gRPC when they need an answer and RabbitMQ when they don't. Driver positions flow through a separate real-time pipeline (Kafka → Redis geo index) that feeds both matching and a live operations map.

Around that core: Prometheus metrics and a Grafana dashboard on every service, distributed tracing across the async hops, a chaos test that kills a pod mid-ride and proves the ride still completes, and CI on every push.

![The ops map: 30 simulated drivers moving through San Francisco over a heatmap of ride requests](docs/images/ops-live.gif)

**Contents:** [Architecture](#architecture) · [Services](#services) · [How a ride works](#how-a-ride-works) · [Driver-location pipeline](#driver-location-pipeline) · [Live map](#live-map) · [Observability](#observability) · [Chaos test](#chaos-test) · [Stack, and why](#stack-and-why) · [Decisions](#decisions) · [Running locally](#running-locally) · [Repo layout](#repo-layout) · [What I learned](#what-i-learned) · [Attribution](#attribution)

## Architecture

```mermaid
flowchart LR
  subgraph Clients
    R[Rider UI]
    D[Driver UI / simulator]
    O[Ops map]
  end

  R & D & O <-->|HTTP + WebSocket| GW[API gateway]

  GW -->|gRPC| TRIP[Trip service]
  GW -->|gRPC| DRV[Driver service]
  TRIP -->|HTTP| OSRM[(OSRM routing)]
  TRIP --- MONGO[(MongoDB)]

  TRIP <-->|events / commands| RMQ{{RabbitMQ}}
  DRV <--> RMQ
  GW <--> RMQ
  PAY[Payment service] <--> RMQ
  PAY -->|Checkout sessions| STRIPE[(Stripe)]
  STRIPE -->|signed webhook| GW

  D -.->|positions| GW
  GW -->|produce| KAFKA{{Kafka: driver.locations}}
  KAFKA --> LOC[Location consumer]
  LOC --> REDIS[(Redis geo index)]
  DRV -->|GEOSEARCH| REDIS
  KAFKA -->|fan-out + replay| GW

  PROM[Prometheus] -.->|scrape /metrics| GW & TRIP & DRV & LOC & PAY
  PROM --> GRAF[Grafana]
```

Two communication styles, used on purpose:

- **gRPC, synchronous** — when the caller needs the answer to continue. The gateway calls the trip service's `PreviewTrip` and `CreateTrip` and returns the result to the browser, and registers drivers with the driver service when their socket connects. Contracts live in [`proto/`](proto/) and the generated code is shared by both sides, so a breaking change fails at compile time, not at runtime.
- **RabbitMQ, asynchronous** — when the caller only needs to announce that something happened. `trip.event.created` doesn't care who is listening; today it's the driver service (find a driver) and the gateway (tell the rider's socket). Adding a consumer never touches the publisher.

And a third path for a different shape of data: **Kafka** carries driver positions, a high-volume stream that several consumers read independently and that needs to be replayable. See [Decisions](#decisions) for why that isn't also RabbitMQ.

## Services

| Service | Talks to | Responsibility |
|---|---|---|
| **api-gateway** | trip, driver (gRPC) · RabbitMQ · Kafka · browsers (HTTP + WebSocket) | The only public entry point. Translates HTTP to gRPC, holds rider, driver and ops WebSocket connections, pushes queue events to the right socket, produces driver positions to Kafka and fans them out to map clients, serves the ops API (recent trips, Kafka replay), and verifies Stripe's webhook. |
| **trip-service** | OSRM (HTTP) · MongoDB · RabbitMQ | Trip lifecycle: route preview, fare estimation per ride package, trip creation, offers and their 15-second timeouts, driver assignment, and completion once the payment is confirmed. |
| **driver-service** | Redis · RabbitMQ · gateway (gRPC) | Driver registration and availability. Consumes `trip.event.created`, finds the nearest available drivers, and offers the trip to them one at a time. |
| **payment-service** | Stripe · RabbitMQ | Consumes `trip.event.driver_assigned`, opens a Stripe Checkout session for the trip's fare (idempotent per trip), and sends the rider the payment link. |
| **location-consumer** | Kafka · Redis | Reads `driver.locations` and maintains the Redis geo index the driver service matches against. |
| **web** | gateway | Next.js rider and driver UI, plus the ops map. |

Each Go service is layered the same way ([trip-service README](services/trip-service/README.md)): `domain` holds the models and the interfaces, `service` holds business logic written against those interfaces, and the outer packages hold the things that touch the outside world (gRPC handlers, the Mongo repository and the Redis index, the RabbitMQ publisher and consumers). The trip service ran on an in-memory repository until persistence arrived; swapping in MongoDB changed which constructor `main.go` calls, which is the point of the layout. The driver service's move from an in-memory index to Redis went the same way.

## How a ride works

```mermaid
sequenceDiagram
  participant Rider
  participant GW as API gateway
  participant Trip as Trip service
  participant Drv as Driver service
  participant Driver
  participant Pay as Payment service
  participant Stripe

  Rider->>GW: POST /trip/preview
  GW->>Trip: gRPC PreviewTrip
  Trip->>Trip: OSRM route + fare per package
  Trip-->>GW: route, fares
  GW-->>Rider: preview

  Rider->>GW: POST /trip/start
  GW->>Trip: gRPC CreateTrip
  Trip--)Drv: trip.event.created
  Drv->>Drv: nearest available drivers (Redis GEOSEARCH)
  Drv--)Trip: driver.cmd.trip_request (records the offer)
  Drv--)Driver: driver.cmd.trip_request (via gateway WebSocket)
  Driver--)GW: driver.cmd.trip_accept
  GW--)Trip: driver.cmd.trip_accept
  Trip--)Rider: trip.event.driver_assigned (via gateway WebSocket)
  Trip--)Pay: trip.event.driver_assigned
  Pay->>Stripe: create Checkout session (idempotency key = trip ID)
  Pay--)Rider: payment.event.session_created (via gateway WebSocket)
  Rider->>Stripe: pays on the hosted Checkout page
  Stripe->>GW: POST /webhooks/stripe (signed)
  GW--)Trip: payment.event.success
  Trip--)Rider: trip.event.completed (via gateway WebSocket)
```

Solid arrows are request/response; open arrows are messages on the broker. If a driver declines or doesn't answer, the driver service offers the trip to the next-nearest driver, and publishes `trip.event.no_drivers_found` when the list runs out. An offer nobody answers is declined on the driver's behalf after 15 seconds.

Payment is the trip's last step: there is no in-ride phase, so the rider pays once a driver is assigned. Stripe's signed webhook, not the browser coming back from Checkout, is what completes the trip: anyone can type the success URL, but only Stripe can sign an event with the endpoint's secret. The gateway checks the signature and the timestamp (so an old delivery can't be replayed), answers 5xx if it can't hand the payment on so Stripe retries, and the trip service ignores a second payment for a trip that's already complete. Checkout opens in a new tab, and the ride's own tab changes to "completed" when the webhook's event reaches its socket.

**Messaging details that matter:**

- One topic exchange for trips, routing keys named `<service>.<event|cmd>.<name>` ([`shared/contracts/amqp.go`](shared/contracts/amqp.go)). Events say what happened; commands ask one recipient to do something. The naming makes it obvious which is which when reading a consumer.
- Queues are durable, messages are persistent, and consumers ack manually *after* the work succeeds. A service that dies mid-message gets the message again when it comes back.
- Failed handlers retry with exponential backoff ([`shared/retry`](shared/retry/retry.go)); messages that keep failing go to a dead-letter queue instead of looping forever.
- Every message carries an owner ID, so the gateway knows which WebSocket connection to push it to without the publishing service knowing sockets exist.

The full exchange, queue and binding map is in [docs/architecture/messaging.md](docs/architecture/messaging.md).

## Driver-location pipeline

Driver positions are the highest-volume data in the system, and three things need them at once: matching, the live map, and trip replay. They travel on their own path, and the driver service holds no fleet state in memory, so any replica can match and a restart loses nothing.

```
driver app ──WebSocket──▶ gateway ──produce──▶ Kafka topic: driver.locations (key = driver ID)
                                                   │
                        ┌──────────────────────────┼────────────────────────┐
                        ▼                          ▼                        ▼
               location-consumer           gateway fan-out            replay reader
               (consumer group)       (every replica reads    (seek by timestamp)
                        │                all partitions)
                        ▼
              Redis: GEOADD drivers:geo:<package>
                        ▲
                        │ GEOSEARCH … BYRADIUS … ASC COUNT n
                  driver-service
```

- **Keyed by driver ID**, so all of one driver's positions land on one partition and stay in order. Ordering across drivers doesn't matter.
- **The consumer is idempotent.** `GEOADD` overwrites a driver's previous position, so at-least-once delivery and replays after a crash are harmless. That let me skip exactly-once machinery entirely.
- **Stale drivers expire.** Redis geo sets have no per-member TTL, so the consumer also writes each driver's last-seen time to a sorted set, and a sweeper removes drivers who have stopped reporting from both. Without this, a driver who closed the app would stay matchable forever.
- **Matching is one Redis call**: nearest drivers within a radius, sorted by distance, from the geo set of the trip's ride package (one set per package, because `GEOSEARCH` can't filter members by attribute). A driver with an offer out is claimed in the same Redis with an atomic script, so two driver-service replicas matching at once never offer one driver two trips. Any replica can match, because the state is no longer inside the process.
- **The gateway reads the stream too**, to show riders the cars around them. Each gateway replica reads every partition directly rather than joining a consumer group: a rider on any replica can have drivers on any partition, and a group would split them up.
- **A driver simulator** drives the whole thing in development: it replays a fleet of drivers along real OSRM routes, so the map and the matcher have realistic movement without anyone holding a phone.

## Live map

An operations view at `/ops` in the web app, built with MapLibre GL and deck.gl:

- **Moving drivers** — positions streamed from the gateway's Kafka fan-out over WebSocket.
- **Demand heatmap** — trip requests bucketed into H3 hexagons. Hexagons have uniform neighbour distance, which square geohash cells don't, so density reads correctly in every direction.
- **Trip replay** — a scrubber that re-reads a trip's positions from Kafka by timestamp. This is the feature that justifies keeping locations in a log: the history is already there, nothing extra is stored for it. Payment completes a trip right after assignment, before any driving, so there's no drop-off time to stop at: a replay reads from the request to 20 minutes after assignment.
- **Ops panel** — consumer lag, matches per minute and match latency, read from Prometheus.

The rider and driver screens use Leaflet, which is plenty for one route and a handful of markers. The ops map uses MapLibre GL with deck.gl because it draws a whole fleet and a hexagon layer on the GPU.

![The ops map with 30 drivers, demand hexagons and the ops panel](docs/images/ops-map.png)

![Replaying a trip: the driver's trail read back from Kafka, over the planned route](docs/images/ops-replay.png)

The rider's screen, with the drivers within 5 km:

![The rider map with nearby drivers](docs/images/rider-map.png)

## Observability

- **Metrics:** every service exposes `/metrics`. Beyond the Go runtime defaults I record request rate, error rate and duration per gRPC method and HTTP route, messages published/consumed/dead-lettered per routing key, match latency (trip created → driver offered) as a histogram, Kafka consumer lag for the location consumer, and Checkout sessions opened and Stripe webhooks received, by result.
- **Dashboard:** one Grafana dashboard, provisioned from a JSON file in the repo so it comes up with the cluster: traffic and errors per service, match latency percentiles, consumer lag, queue depth, and payments.
- **Tracing:** OpenTelemetry spans exported to Jaeger. Trace context travels through gRPC metadata *and* through RabbitMQ message headers, so one trace follows a ride from the rider's HTTP request through the async hops to the driver's assignment and the payment service's call to Stripe (18 spans across four services). Stripe's webhook starts a trace of its own, since Stripe doesn't carry Flagdown's trace context. Without the header propagation, every trace would stop at the first queue. The driver's answer is the one hop with no headers at all: it comes back over a WebSocket. The gateway that delivered the offer is the one holding that driver's socket, so it keeps the offer's trace context and continues it when the answer arrives.

![The Grafana dashboard during a simulator run](docs/images/grafana.png)

![One ride as one Jaeger trace: 14 spans across three services, with the driver's accept 1.7 s in](docs/images/jaeger-ride-trace.png)

## Chaos test

The claim "the system recovers" is cheap, so there is a test for it. `make chaos` drives a real rider and driver through the gateway. With a ride in flight — trip offered to the driver, not yet answered — it deletes the trip-service pod, has the driver accept while no trip service exists, and asserts that:

1. Kubernetes replaces the pod,
2. the `driver.cmd.trip_accept` message waits in the durable queue while nothing consumes it,
3. the replacement assigns the driver and the rider's socket gets the update,
4. nothing was processed twice: the trip document was written exactly three times (created, offered, assigned).

The one moment it can't hit reliably, a consumer dying while it holds a message it hasn't acked, has its own test against a real broker: it kills the consumer's connection and checks the message is redelivered.

It passes because of choices made earlier, not because of anything in the test: trip state lives in MongoDB rather than in process memory, queues are durable with manual acks, startup connections retry with backoff, and handlers are idempotent on trip ID. It's over in about two seconds, faster than Prometheus scrapes, so the dashboard shows little more than one trip-service pod replacing another. The queued accept is visible only to the test, which reads the queue straight from the broker.

## Stack, and why

| | Used for | Why this one |
|---|---|---|
| **Go** | All backend services | Small static binaries and cheap concurrency: one goroutine per WebSocket connection and per consumer is the natural way to write it. It was also new to me, which was part of the point. |
| **gRPC + Protocol Buffers** | Service-to-service calls | Typed contracts shared by client and server, generated from one `.proto` file. |
| **RabbitMQ** | Events and commands | Routing is the feature: topic exchanges and per-consumer queues fit "this happened, whoever cares" and "you, do this". Per-message acks and dead-lettering come built in. |
| **Kafka** | Driver positions | A partitioned, replayable log with independent consumer groups. Three readers consume the same stream at their own pace, and replay is a seek, not a feature I had to build. |
| **Redis (geo)** | Nearest-driver index | `GEOSEARCH` answers "who is closest" in one call, and moving state out of the driver service makes it horizontally scalable. |
| **MongoDB** | Trips and fares | A trip is one document that grows as it moves through its lifecycle (route, fare, driver, payment); no joins are needed to read it. |
| **WebSockets** | Gateway ↔ browsers | Trip offers, assignment updates and map positions are server-initiated; polling would be slower and heavier. |
| **Stripe Checkout** | Payments (test mode) | Hosted payment page, so card data never touches my services. A webhook is the source of truth for success, not the browser redirect. |
| **OSRM** | Routing | Real road routes and durations without an API key. |
| **Kubernetes + Tilt** | Running it all | Every service is a Deployment with its own config and probes. Tilt rebuilds and live-syncs a service's binary into its pod on save, so the local loop is seconds even with everything running in a cluster. |
| **Prometheus, Grafana, OpenTelemetry, Jaeger** | Metrics and tracing | Pull-based metrics suit short-lived pods; traces answer "where did this ride spend its time" across async hops. |
| **GitHub Actions** | CI | `go vet` and race-enabled tests on every push. |
| **Next.js, React, Tailwind, Leaflet, MapLibre GL, deck.gl, H3** | Web UI and ops map | Leaflet for the rider and driver screens; MapLibre + deck.gl for GPU-rendered fleet and H3 hexagon layers on the ops map. |

## Decisions

The choices that shaped the system, with what each was chosen over:

- **Two brokers, not one.** Commands and events are low-volume, routed work items where each message should be handled once and then disappear. Locations are a high-volume stream that several consumers read independently and re-read later. RabbitMQ is good at the first and Kafka at the second; forcing either to do both means rebuilding the other's features by hand. The cost is operating two brokers, which I accepted.
- **Redis as the matching index, not the driver service's memory.** In-process state made the driver service a singleton and wiped the fleet on every restart.
- **At-least-once everywhere, idempotent handlers.** I never tried for exactly-once. Position writes overwrite, trip transitions check current state before applying, Checkout sessions are created with the trip ID as Stripe's idempotency key, and the chaos test asserts no double-processing.
- **Pin minikube to the Docker runtime.** Tilt builds images straight into the cluster's Docker daemon; minikube's newer containerd default has no such daemon and the failure looks like a registry credentials error. That one cost an afternoon.

## Running locally

Prerequisites: Go 1.24+, Docker, kubectl, minikube, Tilt, and `protoc` with the Go plugins if you want to regenerate the gRPC code. For payments, the [Stripe CLI](https://docs.stripe.com/stripe-cli) and a Stripe account's test keys.

```bash
minikube start --driver=docker --container-runtime=docker
tilt up
```

Tilt compiles each service, builds its image, applies the manifests in [`infra/development/k8s`](infra/development/k8s/), and port-forwards the web UI to [localhost:3000](http://localhost:3000) and the gateway to `localhost:8081`. Grafana is on [localhost:3001](http://localhost:3001), Jaeger on [localhost:16686](http://localhost:16686) and Prometheus on [localhost:9090](http://localhost:9090). Editing a Go file recompiles that service and syncs the new binary into its running pod.

Only payments need credentials. Copy [`secrets.example.yaml`](infra/development/k8s/secrets.example.yaml) to `secrets.yaml` in the same folder (it's gitignored) and fill in a Stripe test secret key and the webhook secret that `stripe listen --print-secret` gives you. Tilt then deploys the payment service and runs `stripe listen`, which forwards the account's events to the gateway's webhook. Without the file everything else runs and payments are switched off. Pay with Stripe's test card 4242 4242 4242 4242.

```bash
make simulate         # 30 simulated drivers around San Francisco; ARGS="-drivers 50" for more
make chaos            # the recovery test described under Chaos test
make generate-proto   # after editing anything in proto/
```

## Repo layout

```
proto/                  gRPC contracts
services/
  api-gateway/          HTTP + WebSocket edge, gRPC clients, Kafka producer and fan-out, ops API
  trip-service/         cmd/, internal/{domain,service,grpc,infrastructure}, pkg/types
  driver-service/       cmd/, internal/{domain,service,grpc,events,index}
  location-consumer/    Kafka → Redis geo index
  payment-service/      cmd/, internal/checkout (Stripe Checkout sessions)
shared/                 generated proto code, contracts (routing keys, WS and HTTP shapes),
                        messaging (RabbitMQ), stream (Kafka), geo (Redis), metrics, tracing,
                        retry, env
infra/
  development/          Dockerfiles, Kubernetes manifests and the Grafana dashboard used by Tilt
  production/           multi-stage Dockerfiles + manifests, so far for the gateway and trip service
tools/                  chaos test, driver and rider simulator, service scaffolding
web/                    Next.js app: rider UI, driver UI, /ops map
docs/                   messaging map, README images
```

## What I learned

I came to this from Python and JavaScript, with a production Flask/React/PostgreSQL product ([JustBook](https://justbookapp.com)) behind me — a monolith, deliberately. This project was about the things a monolith never makes you face.

- **Go changes how you write failure.** Errors are values you handle at every call, not exceptions that bubble. It felt verbose for a week, and then I noticed I could read any function and see every way it fails. Implicit interfaces were the other shift: the trip service defines the repository interface *it* needs, and the Mongo and in-memory implementations satisfy it without declaring anything.
- **`context` is the spine of a Go service.** Deadlines and cancellation flow from the HTTP request through gRPC into the database call. In Python I'd never had one object that did that.
- **The hard part of microservices is the space between them.** Each service is small and easy. Deciding what is a synchronous call and what is an event, what happens when a consumer dies mid-message, and how to follow one ride from service to service — that's where the time went, and it's where the design is.
- **Delivery guarantees are a design input.** Once I accepted at-least-once delivery, idempotent handlers stopped being a nicety and became the requirement everything else leans on. The chaos test is really a test of that one property.
- **Pick the data structure, then the database.** "Nearest driver" is a geo query, "what happened on this trip" is a log replay, "the trip" is a document. Each store is there because of the shape of one question.
- **Local Kubernetes is a skill of its own.** The minikube runtime problem taught me more about how images actually reach a cluster than any tutorial did, because nothing in the error message pointed at the cause.
- **Writing decisions down as I made them** was the cheapest useful habit. I kept a log with one entry per non-obvious choice: what, why, over what, and what would change my mind. Several entries were wrong the first time I wrote them, and having to fill in the last field is how I found out.

What I'd do differently: define the metrics before writing the service instead of after, and add the persistent store first. While trips lived in memory, every rebuild of the trip service wiped the rides in flight, which made the ride loop slow to test.

## Attribution

The project scaffold — the Next.js rider/driver UI, the Tiltfile skeleton, and parts of `shared/` — comes from [codealong-dev/microservices-go-starter](https://github.com/codealong-dev/microservices-go-starter), the starter for Tiago Taquelim's course *Complete Microservices with Go*. I copied it in rather than forking, and wrote the services by following the course in my own repo. The gateway, trip, driver and payment services follow the course's design; the location pipeline, Redis matching, metrics and dashboard, chaos test, CI and ops map are my own.

## Author

Vinith Ramaswamy · [LinkedIn](https://www.linkedin.com/in/vinith-ramaswamy-6a5964200) · [justbookapp.com](https://justbookapp.com)
