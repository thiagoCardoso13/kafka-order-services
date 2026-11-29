package com.thiago.orders.payment;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final PaymentSimulator payments;
    private final PaymentStore store;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;

    OrderPlacedListener(PaymentSimulator payments, PaymentStore store, KafkaTemplate<String, String> kafka,
            JsonMapper json) {
        this.payments = payments;
        this.store = store;
        this.kafka = kafka;
        this.json = json;
    }

    /**
     * Charges an order once. A repeated delivery does not charge again: it sends the stored result again,
     * because the first attempt may have stopped before Kafka received it. The offset is committed only
     * after Kafka accepted the result.
     */
    @KafkaListener(topics = PaymentTopics.ORDERS_PLACED)
    void on(String message) throws InterruptedException, ExecutionException, TimeoutException {
        OrderPlaced order = json.readValue(message, OrderPlaced.class);
        UUID orderId = Objects.requireNonNull(order.orderId(), "orderId");
        String result = store.findResult(orderId).orElseGet(() -> charge(order));
        kafka.send(PaymentTopics.PAYMENTS_RESULTS, orderId.toString(), result).get(15, TimeUnit.SECONDS);
    }

    private String charge(OrderPlaced order) {
        PaymentResult result = payments.pay(order);
        String message = json.writeValueAsString(result);
        store.save(result, message);
        log.info("Payment for order {}: {}", result.orderId(), result.status());
        return message;
    }
}
