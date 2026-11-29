package com.thiago.orders.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.UUID;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class NotificationFlowTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    @Autowired
    private KafkaTemplate<String, String> template;

    @Autowired
    private NotificationRepository notifications;

    @Autowired
    private MockMvc mvc;

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "SUCCEEDED | null                | Your order is confirmed  | We received your payment of 49.90 EUR.",
            "FAILED    | \"AMOUNT_OVER_LIMIT\" | Your order was cancelled | Your payment of 49.90 EUR was declined because it is over the limit.",
            "FAILED    | \"SOMETHING_NEW\"     | Your order was cancelled | Your payment of 49.90 EUR was declined."})
    void recordsTheMessageForEachOutcome(String outcome, String reason, String subject, String body) throws Exception {
        UUID orderId = UUID.randomUUID();

        send(orderId, result(orderId, outcome, reason));

        await(orderId);
        mvc.perform(get("/notifications").param("orderId", orderId.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].recipient").value("ana@example.com"))
                .andExpect(jsonPath("$[0].subject").value(subject))
                .andExpect(jsonPath("$[0].body").value(body));
    }

    @Test
    void skipsMessagesItCannotUnderstandAndCarriesOn() {
        UUID orderId = UUID.randomUUID();

        send(orderId, "not json");
        send(orderId, "{\"orderId\": \"" + orderId + "\"}");
        send(orderId, result(orderId, "SUCCEEDED", "null"));

        await(orderId);
        assertThat(notifications.findByOrderIdOrderByCreatedAt(orderId)).hasSize(1);
    }

    @Test
    void rejectsARequestWithoutAnOrderId() throws Exception {
        mvc.perform(get("/notifications")).andExpect(status().isBadRequest());
    }

    @Test
    void reportsUp() throws Exception {
        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    private static String result(UUID orderId, String outcome, String reason) {
        return """
                {"orderId": "%s", "status": "%s", "reason": %s, "customerEmail": "ana@example.com",
                 "amount": 49.90, "currency": "EUR"}
                """.formatted(orderId, outcome, reason);
    }

    private void send(UUID key, String message) {
        template.send(NotificationTopics.PAYMENTS_RESULTS, key.toString(), message);
    }

    private void await(UUID orderId) {
        Awaitility.await().atMost(Duration.ofSeconds(20))
                .until(() -> !notifications.findByOrderIdOrderByCreatedAt(orderId).isEmpty());
    }
}
