# Kafka order services: plan

An order is placed, paid and announced by three services that share no database and never
call each other directly: they only exchange Kafka events.

## Goal

Show Kafka, event-driven design and Java back-end skills, including what happens when things
fail. Everything must be free and must not require a payment card.

## Design

```
client -> order-service --OrderPlaced--> payment-service
               ^                              |
               +--PaymentSucceeded/Failed-----+
                                              |
          notification-service <--------------+
```

- Java 21, Spring Boot 4.2, Spring for Apache Kafka, Maven multi-module.
- Apache Kafka 4.4 in KRaft mode, PostgreSQL, Docker Compose.
- Payment is simulated. No real payment provider and no real e-mails.

## Hosting

No permanent live demo: a broker plus three JVMs does not fit the free web hosting used by the
other projects, and no free managed Kafka without a payment card has been confirmed. The project
is shown with `docker compose up`, an architecture diagram and a demo GIF. The README must not
claim a deployment. A GitHub Codespaces setup may be added as a way to try it (check its free
quota first).

## Phases

0. Skeleton: three services with health checks, Kafka in Compose, tests, CI.
1. Order service: REST API, PostgreSQL, publish `OrderPlaced`. Event contracts documented. Done on
   2026-11-29 ([EVENTS.md](EVENTS.md)); the event can be lost if Kafka stays down, until phase 4.
2. Payment service: consume orders, simulate the payment, publish the result. The order service
   updates the order status (confirmed or cancelled). Done on 2026-11-29: payments above
   1000.00 EUR fail; checked in Compose that an order placed while the payment service is stopped
   is confirmed after it starts again.
3. Notification service: consume results and record the message that would be sent. Done on
   2026-11-29, with its own database and `GET /notifications?orderId=`.
4. Reliability: transactional outbox, idempotent consumers, retries and a dead-letter topic.
   Done on 2026-11-29 (details and limitations in [EVENTS.md](EVENTS.md)). payment-service got
   its own database.
5. End-to-end tests with Testcontainers, including duplicate delivery and a service being down.
   Done on 2026-11-29 in `e2e-tests`.
6. Present: README, diagram, demo GIF, portfolio, LinkedIn. README, GIF, portfolio and
   LinkedIn project entry done on 2026-11-29; the LinkedIn post is scheduled for 2027-01-12.
