# Kafka order services

Order, payment and notification services in Java that talk to each other through Kafka events.

**Work in progress.** Only the skeleton exists: three empty services with health checks and a
Kafka broker. No events are produced or consumed yet. See [the plan](docs/PLAN.md).

## Run

Needs Docker.

```bash
docker compose up --build --wait
```

Health checks: http://localhost:8081/actuator/health (order), 8082 (payment), 8083 (notification).

## Test

Needs Java 21.

```bash
./mvnw verify
```
