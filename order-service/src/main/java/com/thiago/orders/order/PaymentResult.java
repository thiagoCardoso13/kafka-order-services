package com.thiago.orders.order;

import java.util.UUID;

/** The fields this service reads from {@link OrderTopics#PAYMENTS_RESULTS}; see docs/EVENTS.md. */
record PaymentResult(UUID orderId, Status status, String reason) {

    enum Status {
        SUCCEEDED,
        FAILED
    }
}
