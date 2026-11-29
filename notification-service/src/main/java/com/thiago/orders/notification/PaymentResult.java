package com.thiago.orders.notification;

import java.math.BigDecimal;
import java.util.UUID;

/** The fields this service reads from {@code payments.results}; see docs/EVENTS.md. */
record PaymentResult(UUID orderId, Status status, String reason, String customerEmail, BigDecimal amount,
        String currency) {

    enum Status {
        SUCCEEDED,
        FAILED
    }
}
