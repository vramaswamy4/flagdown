# Roadmap

- [x] Course build: gateway, trip, driver services, gRPC, async messaging, Kubernetes
- [x] README: services table + architecture, and starter attribution (starter has no LICENSE)
- [x] CI: vet and race-enabled tests on every push, against real RabbitMQ, MongoDB, Redis and Kafka
- [x] MongoDB persistence with optimistic concurrency
- [x] Retries with backoff and a dead-letter queue
- [x] Chaos test: pod kill mid-ride
- [x] Driver-location pipeline: Kafka → consumer → Redis geo → nearest-driver matching
- [x] Driver simulator (OSRM routes) and simulated riders
- [x] Prometheus + Grafana, OpenTelemetry tracing to Jaeger
- [x] Live map: moving drivers, H3 demand heatmap, trip replay
- [x] Ops panel in the UI (lag, matches/min, p95 match latency)
- [x] Payments: payment service, Stripe Checkout, webhook
- [ ] Deploy to a real cluster (GKE)
