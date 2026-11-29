package com.thiago.orders.payment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Event published to {@link PaymentTopics#PAYMENTS_RESULTS}. The contract is described in docs/EVENTS.md. */
record PaymentResult(
        UUID eventId,
        Instant occurredAt,
        UUID orderId,
        Status status,
        String reason,
        String customerEmail,
        BigDecimal amount,
        String currency) {

    enum Status {
        SUCCEEDED,
        FAILED
    }
}
