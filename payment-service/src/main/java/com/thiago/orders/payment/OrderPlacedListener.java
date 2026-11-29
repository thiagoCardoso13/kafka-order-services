package com.thiago.orders.payment;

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
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;

    OrderPlacedListener(PaymentSimulator payments, KafkaTemplate<String, String> kafka, JsonMapper json) {
        this.payments = payments;
        this.kafka = kafka;
        this.json = json;
    }

    /**
     * Waits for Kafka to accept the result before returning. The offset of the order is committed only after
     * that, so a crash in between means the order is processed again rather than forgotten.
     */
    @KafkaListener(topics = PaymentTopics.ORDERS_PLACED)
    void on(String message) throws InterruptedException, ExecutionException, TimeoutException {
        PaymentResult result = payments.pay(json.readValue(message, OrderPlaced.class));
        kafka.send(PaymentTopics.PAYMENTS_RESULTS, result.orderId().toString(), json.writeValueAsString(result))
                .get(10, TimeUnit.SECONDS);
        log.info("Payment for order {}: {}", result.orderId(), result.status());
    }
}
