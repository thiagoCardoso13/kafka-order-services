# Kafka order services

Order, payment and notification services in Java that talk to each other through Kafka events.

**Work in progress.** The order service stores orders in PostgreSQL and publishes an `OrderPlaced`
event to Kafka. The payment service consumes it, simulates the payment and publishes the result,
which confirms or cancels the order. The notification service records the message that would be sent
to the customer (no e-mail is sent). Events go through a transactional outbox, consumers cope with
repeated events, and failing messages are retried and then moved to dead-letter topics. See [the plan](docs/PLAN.md)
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

`GET /orders/{id}` returns the order: `PENDING` at first, then `CONFIRMED`, or `CANCELLED` when the
total is above 1000.00 EUR (the payment is simulated). `scripts/smoke.sh` tries both and shows the
events in Kafka, then stops Kafka
and checks that an order placed meanwhile is settled once it is back.

`GET http://localhost:8083/notifications?orderId={id}` shows the message the customer would receive.

## Test

Needs Java 21 and Docker. The tests use real Kafka and PostgreSQL containers (Testcontainers).

- Each service is tested on its own, including repeated events, retries and dead letters.
- [`e2e-tests`](e2e-tests) then runs the three packaged services together and checks the whole
  flow, a repeated delivery, and orders placed while the payment or notification service is down.

```bash
./mvnw verify
```
