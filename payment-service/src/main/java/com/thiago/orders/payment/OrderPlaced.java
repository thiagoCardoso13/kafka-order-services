package com.thiago.orders.payment;

import java.math.BigDecimal;
import java.util.UUID;

/** The fields this service reads from {@code orders.placed}; see docs/EVENTS.md. */
record OrderPlaced(UUID orderId, String customerEmail, BigDecimal totalAmount, String currency) {
}
