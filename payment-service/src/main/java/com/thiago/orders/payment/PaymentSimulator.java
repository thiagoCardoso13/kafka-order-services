package com.thiago.orders.payment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Stands in for a payment provider: no money moves. The outcome depends only on the amount, so it can be
 * chosen when trying the project and is the same if an order is delivered twice.
 */
@Component
class PaymentSimulator {

    static final String AMOUNT_OVER_LIMIT = "AMOUNT_OVER_LIMIT";

    private final BigDecimal limit;

    PaymentSimulator(@Value("${payment.limit}") BigDecimal limit) {
        this.limit = limit;
    }

    PaymentResult pay(OrderPlaced order) {
        Objects.requireNonNull(order.orderId(), "orderId");
        boolean accepted = order.totalAmount().compareTo(limit) <= 0;
        return new PaymentResult(UUID.randomUUID(), Instant.now(), order.orderId(),
                accepted ? PaymentResult.Status.SUCCEEDED : PaymentResult.Status.FAILED,
                accepted ? null : AMOUNT_OVER_LIMIT,
                order.customerEmail(), order.totalAmount(), order.currency());
    }
}
