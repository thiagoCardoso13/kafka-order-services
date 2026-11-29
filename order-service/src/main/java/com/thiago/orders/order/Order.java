package com.thiago.orders.order;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OrderColumn;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "orders")
public class Order {

    @Id
    private UUID id;

    @Column(name = "customer_email", nullable = false)
    private String customerEmail;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    @Column(name = "payment_failure_reason")
    private String paymentFailureReason;

    @Column(name = "total_amount", nullable = false)
    private BigDecimal totalAmount;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "order_items", joinColumns = @JoinColumn(name = "order_id"))
    @OrderColumn(name = "line_number")
    private List<OrderItem> items = new ArrayList<>();

    protected Order() {
    }

    public static Order place(String customerEmail, List<OrderItem> items) {
        Order order = new Order();
        order.id = UUID.randomUUID();
        order.customerEmail = customerEmail;
        order.status = OrderStatus.PENDING;
        order.items = new ArrayList<>(items);
        order.totalAmount = items.stream().map(OrderItem::lineTotal).reduce(BigDecimal.ZERO, BigDecimal::add)
                .setScale(2);
        // PostgreSQL keeps microseconds: truncate so the saved and the returned values match.
        order.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return order;
    }

    /**
     * Applies the payment outcome to a pending order. An order that already has an outcome is left alone,
     * so receiving the same result twice does no harm.
     *
     * @return whether the order changed
     */
    public boolean applyPayment(boolean succeeded, String failureReason) {
        if (status != OrderStatus.PENDING) {
            return false;
        }
        status = succeeded ? OrderStatus.CONFIRMED : OrderStatus.CANCELLED;
        paymentFailureReason = succeeded ? null : failureReason;
        return true;
    }

    public String getPaymentFailureReason() {
        return paymentFailureReason;
    }

    public UUID getId() {
        return id;
    }

    public String getCustomerEmail() {
        return customerEmail;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public List<OrderItem> getItems() {
        return List.copyOf(items);
    }
}
