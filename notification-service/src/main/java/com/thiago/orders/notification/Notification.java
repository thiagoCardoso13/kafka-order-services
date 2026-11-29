package com.thiago.orders.notification;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

/** A message that would be sent to the customer. Nothing is really sent. */
@Entity
@Table(name = "notifications")
public class Notification {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(nullable = false)
    private String recipient;

    @Column(nullable = false)
    private String subject;

    @Column(nullable = false)
    private String body;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected Notification() {
    }

    static Notification about(PaymentResult result) {
        Objects.requireNonNull(result.status(), "status");
        String amount = result.amount().setScale(2, RoundingMode.UNNECESSARY).toPlainString() + " "
                + Objects.requireNonNull(result.currency(), "currency");
        boolean paid = result.status() == PaymentResult.Status.SUCCEEDED;

        Notification notification = new Notification();
        notification.id = UUID.randomUUID();
        notification.orderId = Objects.requireNonNull(result.orderId(), "orderId");
        notification.recipient = Objects.requireNonNull(result.customerEmail(), "customerEmail");
        notification.subject = paid ? "Your order is confirmed" : "Your order was cancelled";
        notification.body = paid
                ? "We received your payment of " + amount + "."
                : "Your payment of " + amount + " was declined" + explain(result.reason()) + ".";
        notification.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        return notification;
    }

    private static String explain(String reason) {
        // An unknown reason is not shown to the customer: it is an internal code.
        return "AMOUNT_OVER_LIMIT".equals(reason) ? " because it is over the limit" : "";
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public String getRecipient() {
        return recipient;
    }

    public String getSubject() {
        return subject;
    }

    public String getBody() {
        return body;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
