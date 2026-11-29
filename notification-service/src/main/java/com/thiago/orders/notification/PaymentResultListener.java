package com.thiago.orders.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
class PaymentResultListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentResultListener.class);

    private final NotificationRepository notifications;
    private final JsonMapper json;

    PaymentResultListener(NotificationRepository notifications, JsonMapper json) {
        this.notifications = notifications;
        this.json = json;
    }

    @KafkaListener(topics = NotificationTopics.PAYMENTS_RESULTS)
    void on(String message) {
        Notification notification = Notification.about(json.readValue(message, PaymentResult.class));
        // Results of one order share a partition, so they arrive one at a time; the unique constraint backs this up.
        if (notifications.existsByOrderId(notification.getOrderId())) {
            log.info("Order {} was already notified, ignoring a repeated result", notification.getOrderId());
            return;
        }
        notifications.save(notification);
        // The recipient is left out of the log on purpose: it is personal data.
        log.info("Would notify order {}: {}", notification.getOrderId(), notification.getSubject());
    }
}
