package com.thiago.orders.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Event published to {@link OrderTopics#ORDERS_PLACED}. The contract is described in docs/EVENTS.md. */
public record OrderPlaced(
        UUID eventId,
        Instant occurredAt,
        UUID orderId,
        String customerEmail,
        BigDecimal totalAmount,
        String currency) {

    static OrderPlaced of(Order order) {
        return new OrderPlaced(UUID.randomUUID(), order.getCreatedAt(), order.getId(), order.getCustomerEmail(),
                order.getTotalAmount(), "EUR");
    }
}
