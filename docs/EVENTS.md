# Events

Events are JSON strings. The message key is the order id, so all events of one order stay in the
same partition and in order. Services share no code: each one defines the fields it reads and
should ignore the ones it does not know.

## `orders.placed`

Published by order-service after an order is committed. 3 partitions. No consumer yet.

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

## Known limitation

The event is sent after the database commit and waits only in the producer's memory until Kafka
accepts it. If Kafka stays unreachable (the producer gives up after 2 minutes by default) or the
service stops first, the order is saved but the event is lost. Phase 4 replaces this with a
transactional outbox.
