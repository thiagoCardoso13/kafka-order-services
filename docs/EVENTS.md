# Events

Events are JSON strings. The message key is the order id, so all events of one order stay in the
same partition and in order. Services share no code: each one defines the fields it reads and
should ignore the ones it does not know.

## `orders.placed`

Published by order-service after an order is committed. 3 partitions. Consumed by payment-service.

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
| `eventId` | Unique per event; consumers will use it to ignore duplicates. |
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

An event can be delivered more than once: a consumer that stops before committing its offset reads
the event again. A repeated order produces a second result with a new `eventId`; order-service
ignores it because the order is no longer pending. notification-service does not detect it yet and
records the same message again (fixed in phase 4).

## Known limitations

The event is sent after the database commit and waits only in the producer's memory until Kafka
accepts it. If Kafka stays unreachable (the producer gives up after 2 minutes by default) or the
service stops first, the order is saved but the event is lost. Phase 4 replaces this with a
transactional outbox.

A consumer that cannot process an event retries it a few times without waiting and then skips it,
logging the error. After a short outage an order can therefore stay `PENDING`, or a notification can be missing. Phase 4 adds delayed
retries and a dead-letter topic.
