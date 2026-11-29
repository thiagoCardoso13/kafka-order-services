package com.thiago.orders.order;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import java.math.BigDecimal;

@Embeddable
public record OrderItem(
        @Column(nullable = false) String product,
        @Column(nullable = false) int quantity,
        @Column(name = "unit_price", nullable = false) BigDecimal unitPrice) {

    BigDecimal lineTotal() {
        return unitPrice.multiply(BigDecimal.valueOf(quantity));
    }
}
