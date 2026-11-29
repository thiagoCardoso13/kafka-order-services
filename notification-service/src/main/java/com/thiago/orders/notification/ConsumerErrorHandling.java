package com.thiago.orders.notification;

import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

/**
 * A message that fails is retried with growing delays and then moved to a dead-letter topic of this service,
 * where it is kept with the error in its headers. Retries block the partition, which keeps events in order.
 */
@Configuration
class ConsumerErrorHandling {

    static final String DEAD_LETTERS = "payments.results.notification-service.dlt";

    @Bean
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(DEAD_LETTERS).partitions(3).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler errorHandler(KafkaOperations<String, String> kafka,
            @Value("${consumer.retry.initial-delay}") Duration initialDelay,
            @Value("${consumer.retry.max-retries}") int maxRetries) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, error) -> new TopicPartition(DEAD_LETTERS, record.partition()));
        var backOff = new ExponentialBackOff(initialDelay.toMillis(), 2.0);
        backOff.setMaxAttempts(maxRetries);
        var handler = new DefaultErrorHandler(recoverer, backOff);
        // A message that cannot be read or lacks a required field will never succeed: no point in retrying.
        handler.addNotRetryableExceptions(JacksonException.class, NullPointerException.class);
        return handler;
    }
}
