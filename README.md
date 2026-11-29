# Kafka order services

Order, payment and notification services in Java that talk to each other through Kafka events.

**Work in progress.** The order service stores orders in PostgreSQL and publishes an `OrderPlaced`
event to Kafka. The payment and notification services are still empty. See [the plan](docs/PLAN.md)
and [the event contracts](docs/EVENTS.md).

## Run

Needs Docker.

```bash
docker compose up --build --wait
```

Health checks: http://localhost:8081/actuator/health (order), 8082 (payment), 8083 (notification).

## Try it

```bash
curl -i -X POST http://localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"ana@example.com","items":[{"product":"Keyboard","quantity":2,"unitPrice":24.95}]}'
```

`GET /orders/{id}` returns the order. `scripts/smoke.sh` places an order and shows its event in Kafka.

## Test

Needs Java 21 and Docker (the tests start PostgreSQL and Kafka with Testcontainers).

```bash
./mvnw verify
```
