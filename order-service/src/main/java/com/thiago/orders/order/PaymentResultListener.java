package com.thiago.orders.order;

import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Component
class PaymentResultListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentResultListener.class);

    private final OrderRepository orders;
    private final JsonMapper json;

    PaymentResultListener(OrderRepository orders, JsonMapper json) {
        this.orders = orders;
        this.json = json;
    }

    @Transactional
    @KafkaListener(topics = OrderTopics.PAYMENTS_RESULTS)
    void on(String message) {
        PaymentResult result = json.readValue(message, PaymentResult.class);
        // A message without a status must not be read as a failure and cancel the order.
        Objects.requireNonNull(result.status(), "status");
        orders.findById(result.orderId()).ifPresentOrElse(
                order -> {
                    if (order.applyPayment(result.status() == PaymentResult.Status.SUCCEEDED, result.reason())) {
                        log.info("Order {} is now {}", order.getId(), order.getStatus());
                    }
                },
                () -> log.warn("Payment result for unknown order {}", result.orderId()));
    }
}
