package com.thiago.orders.order;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Stores an event in the database, inside the caller's transaction: both are saved or neither is. */
@Component
class Outbox {

    private final JdbcClient jdbc;
    private final JsonMapper json;

    Outbox(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    void add(String topic, String key, Object event) {
        jdbc.sql("insert into outbox (topic, message_key, payload) values (?, ?, ?)")
                .params(topic, key, json.writeValueAsString(event))
                .update();
    }
}
