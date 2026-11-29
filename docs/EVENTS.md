# Events

Events are JSON strings. The message key is the order id, so all events of one order stay in the
same partition and in order. Services share no code: each one defines the fields it reads and
should ignore the ones it does not know.

## `orders.placed`

Published by order-service for each new order. 3 partitions. Consumed by payment-service.

```json
{
  "eventId": "0b9c2f0e-2f3a-4a53-9a57-0d3c9a6f1a11",
  "occurredAt": "2026-11-29T10:15:30.123456Z",
  "orderId": "7d1f6c3a-8a0e-4a3e-9a3f-2c1b5d9e4f22",
  "customerEmail": "ana@example.com",
  "totalAmount": 59.40,
  "currency": "EUR"
}
```

| Field | Meaning |
|---|---|
| `eventId` | Unique per event, for tracing. Consumers detect repeats by `orderId`. |
| `occurredAt` | When the order was created (UTC). |
| `orderId` | The order, also the message key. |
| `customerEmail` | Where the notification would go. Use made-up addresses only. |
| `totalAmount`, `currency` | Amount to charge. |

## `payments.results`

Published by payment-service. 3 partitions. Consumed by order-service and
notification-service, each in its own consumer group, so both receive every result.

```json
{
  "eventId": "c504ee6d-2817-429e-9465-9b08cafdb90e",
  "occurredAt": "2026-11-29T10:25:32.972403Z",
  "orderId": "16795b85-0de4-43cd-b7dd-861ca7dfa8c3",
  "status": "FAILED",
  "reason": "AMOUNT_OVER_LIMIT",
  "customerEmail": "ana@example.com",
  "amount": 1200.00,
  "currency": "EUR"
}
```

`status` is `SUCCEEDED` or `FAILED`; `reason` is `null` when it succeeded. The payment is
simulated: it fails when the amount is above 1000.00 EUR. order-service moves a `PENDING` order to
`CONFIRMED` or `CANCELLED` and ignores results for orders that already have an outcome.

## Delivery

Delivery is **at least once**: an event is not lost, but it can arrive more than once. Each side
copes with that.

**Sending (order-service): transactional outbox.** The order and its event are written in the same
database transaction. A relay reads pending events every 500 ms, sends them oldest first and marks
each one only after Kafka accepted it. While Kafka is down, orders are still accepted and their
events wait in the database. A crash between sending and marking sends the event again.

**Receiving: idempotent consumers.**

| Service | A repeated event |
|---|---|
| payment-service | Does not charge again: it stores one payment per order and sends the same result again. |
| order-service | Ignores a result for an order that is no longer `PENDING`. |
| notification-service | Records one notification per order. |

**Failures: retries and dead-letter topics.** A consumer retries a failed message after 1, 2, 4, 8
and 16 seconds, then moves it to its own dead-letter topic, with the error in the record headers.
Messages that can never succeed (unreadable, or missing a required field) go there at once.

| Consumer | Dead-letter topic |
|---|---|
| payment-service | `orders.placed.payment-service.dlt` |
| order-service | `payments.results.order-service.dlt` |
| notification-service | `payments.results.notification-service.dlt` |

## Limitations

- Retries block their partition, so one failing message delays the orders behind it for about half
  a minute. This keeps events of an order in sequence.
- Dead letters are not replayed automatically. After a long database outage someone has to inspect
  them and send them again.
- Sent outbox rows are never deleted.
- payment-service stores the payment before sending the result. With a real payment provider, a
  crash between charging and storing could charge twice: the provider call would need an
  idempotency key.
- One Kafka broker and no replication: this is a local setup.
