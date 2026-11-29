package com.thiago.orders.payment;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Each service declares the topics it uses, so it does not matter which one starts first. */
@Configuration
class PaymentTopics {

    static final String ORDERS_PLACED = "orders.placed";
    static final String PAYMENTS_RESULTS = "payments.results";

    @Bean
    NewTopic ordersPlacedTopic() {
        return TopicBuilder.name(ORDERS_PLACED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic paymentsResultsTopic() {
        return TopicBuilder.name(PAYMENTS_RESULTS).partitions(3).replicas(1).build();
    }
}
