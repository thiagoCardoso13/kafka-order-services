package com.thiago.orders.payment;

import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
class PaymentStore {

    private final JdbcClient jdbc;

    PaymentStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** The result message of an order that was already paid or declined. */
    Optional<String> findResult(UUID orderId) {
        return jdbc.sql("select result_message from payments where order_id = ?")
                .param(orderId)
                .query(String.class)
                .optional();
    }

    void save(PaymentResult result, String message) {
        jdbc.sql("insert into payments (order_id, status, amount, result_message) values (?, ?, ?, ?)")
                .params(result.orderId(), result.status().name(), result.amount(), message)
                .update();
    }
}
