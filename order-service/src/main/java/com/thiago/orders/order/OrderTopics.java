package com.thiago.orders.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class OrderTopics {

    public static final String ORDERS_PLACED = "orders.placed";

    public static final String PAYMENTS_RESULTS = "payments.results";

    @Bean
    NewTopic ordersPlacedTopic() {
        return TopicBuilder.name(ORDERS_PLACED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic paymentsResultsTopic() {
        return TopicBuilder.name(PAYMENTS_RESULTS).partitions(3).replicas(1).build();
    }
}
