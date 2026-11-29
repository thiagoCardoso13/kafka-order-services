# Kafka order services

[![CI](https://github.com/thiagoCardoso13/kafka-order-services/actions/workflows/ci.yml/badge.svg)](https://github.com/thiagoCardoso13/kafka-order-services/actions/workflows/ci.yml)

Three Java services take an order, charge it and notify the customer. They never call each other:
they only exchange Kafka events. The interesting part is what happens when something fails.

![A real run: orders are confirmed or cancelled, and one placed while Kafka is down is settled after it returns](docs/demo.gif)

*Rendered from the output of a real run of [`scripts/demo.sh`](scripts/demo.sh); long waits are shortened.*

Payments and e-mails are simulated. There is no hosted demo: a Kafka broker and three JVMs do not
fit free hosting, so the project runs on your machine with Docker Compose.

## Architecture

```mermaid
flowchart LR
    client([client]) -- POST /orders --> order[order-service]
    order -- "order + event,<br/>one transaction" --> odb[(orders + outbox)]
    odb -- relay --> placed[[orders.placed]]
    placed --> payment[payment-service]
    payment --> pdb[(payments)]
    payment --> results[[payments.results]]
    results -- "confirm / cancel" --> order
    results --> notification[notification-service]
    notification --> ndb[(notifications)]
```

Each consumer also has its own dead-letter topic.

## What happens when things fail

| Problem | What the system does |
|---|---|
| Kafka is down when an order arrives | The order is accepted. Its event waits in a transactional outbox and is sent later. |
| An event is delivered twice | One payment and one notification per order. |
| A consumer hits a temporary error | Retries after 1, 2, 4, 8 and 16 seconds, then moves the message to a dead-letter topic. |
| A message can never be processed | Goes to the dead-letter topic at once; the messages behind it carry on. |
| The payment or notification service is down | Events wait in Kafka until it is back. |

Delivery is at least once, not exactly once. The event formats, the guarantees and what is **not**
covered are in [docs/EVENTS.md](docs/EVENTS.md).

## Stack

Java 21, Spring Boot 4.2, Spring for Apache Kafka, Apache Kafka 4.4 (KRaft), PostgreSQL 17 (one per
service), Flyway, Maven multi-module, Docker Compose, JUnit, Testcontainers, GitHub Actions.

## Run

Needs Docker.

```bash
docker compose up --build --wait
```

```bash
curl -i -X POST http://localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerEmail":"ana@example.com","items":[{"product":"Keyboard","quantity":2,"unitPrice":24.95}]}'
```

| Request | Shows |
|---|---|
| `GET http://localhost:8081/orders/{id}` | The order: `PENDING`, then `CONFIRMED`, or `CANCELLED` above 1000.00 EUR |
| `GET http://localhost:8083/notifications?orderId={id}` | The message the customer would receive |

The APIs have no authentication and the database passwords are local defaults: do not expose this
stack to a network.

- `scripts/demo.sh`: the tour in the GIF.
- `scripts/smoke.sh`: checks the same flows and shows the events in Kafka. CI runs it.

Stop and delete the data with `docker compose down -v`.

## Test

Needs Java 21 and Docker.

```bash
./mvnw verify
```

35 tests against real Kafka and PostgreSQL containers (Testcontainers):

- 30 test each service on its own, including repeated events, retries, dead letters and a paused broker.
- 5 in [`e2e-tests`](e2e-tests) run the three packaged services together: the whole flow, a repeated
  delivery, and orders placed while the payment or notification service is down.

## Licence

[MIT](LICENSE)
