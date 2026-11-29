package com.thiago.orders.order;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;
import tools.jackson.databind.json.JsonMapper;

/**
 * Sends the event only after the order is committed, so consumers never see an order that was rolled back.
 * If Kafka stays unavailable, or the service stops first, the event is lost: the transactional outbox
 * (phase 4) fixes that.
 */
@Component
class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;

    OrderEventPublisher(KafkaTemplate<String, String> kafka, JsonMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    @TransactionalEventListener
    void publish(OrderPlaced event) {
        // The order id is the key: all events of one order go to the same partition and keep their order.
        try {
            kafka.send(OrderTopics.ORDERS_PLACED, event.orderId().toString(), json.writeValueAsString(event))
                    .whenComplete((result, error) -> {
                        if (error != null) {
                            logLost(event, error);
                        }
                    });
        } catch (RuntimeException error) {
            // The order is already saved: failing the request now would make the client place it twice.
            logLost(event, error);
        }
    }

    private void logLost(OrderPlaced event, Throwable error) {
        log.error("OrderPlaced for order {} was not published", event.orderId(), error);
    }
}
