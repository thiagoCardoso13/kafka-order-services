package com.thiago.orders.order;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Sends pending outbox events to Kafka, oldest first, and marks each one only after Kafka accepted it.
 * A crash in between sends the event again: delivery is at least once, so consumers must accept repeats.
 */
@Component
class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;

    OutboxRelay(JdbcClient jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    private record Pending(long position, String topic, String key, String payload) {
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval}")
    @Transactional
    void publishPending() {
        // "skip locked" keeps a second instance of this service from sending the same rows at the same time.
        var pending = jdbc.sql("""
                        select position, topic, message_key, payload from outbox
                        where sent_at is null order by position limit 50 for update skip locked""")
                .query((row, number) -> new Pending(row.getLong("position"), row.getString("topic"),
                        row.getString("message_key"), row.getString("payload")))
                .list();
        for (Pending event : pending) {
            try {
                kafka.send(event.topic(), event.key(), event.payload()).get(15, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException error) {
                // Stop here so later events do not overtake this one; the next run tries again.
                log.warn("Kafka did not accept the event for order {}, will retry: {}", event.key(),
                        error.toString());
                return;
            }
            jdbc.sql("update outbox set sent_at = now() where position = ?").param(event.position()).update();
        }
    }
}
