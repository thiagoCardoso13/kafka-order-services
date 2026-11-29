package com.thiago.orders.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class PaymentFlowTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    @Autowired
    private KafkaTemplate<String, String> template;

    @Autowired
    private JsonMapper json;

    @Autowired
    private MockMvc mvc;

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
            "59.40, SUCCEEDED, null",
            "1000.00, SUCCEEDED, null",
            "1000.01, FAILED, AMOUNT_OVER_LIMIT"})
    void publishesTheOutcomeOfEachOrder(String amount, String expectedStatus, String expectedReason) {
        String orderId = UUID.randomUUID().toString();

        place(orderId, amount);

        List<JsonNode> results = resultsFor(orderId);
        assertThat(results).hasSize(1);
        JsonNode result = results.getFirst();
        assertThat(result.get("status").asString()).isEqualTo(expectedStatus);
        assertThat(result.get("reason").isNull() ? null : result.get("reason").asString()).isEqualTo(expectedReason);
        assertThat(result.get("amount").decimalValue()).isEqualByComparingTo(amount);
        assertThat(result.get("customerEmail").asString()).isEqualTo("ana@example.com");
        assertThat(result.get("eventId").asString()).isNotBlank();
    }

    @Test
    void keepsProcessingAfterAMessageItCannotRead() {
        String orderId = UUID.randomUUID().toString();
        // Same key, so both messages are in the same partition and in this order.
        template.send(PaymentTopics.ORDERS_PLACED, orderId, "not json");

        place(orderId, "10.00");

        assertThat(resultsFor(orderId)).hasSize(1);
    }

    @Test
    void reportsUp() throws Exception {
        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    private void place(String orderId, String amount) {
        // Includes a field this service does not know, which must be ignored.
        template.send(PaymentTopics.ORDERS_PLACED, orderId, """
                {"eventId": "%s", "orderId": "%s", "customerEmail": "ana@example.com",
                 "totalAmount": %s, "currency": "EUR", "addedLater": true}
                """.formatted(UUID.randomUUID(), orderId, amount));
    }

    private List<JsonNode> resultsFor(String orderId) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(PaymentTopics.PAYMENTS_RESULTS));
            var found = new ArrayList<JsonNode>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (found.isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(record -> {
                    if (orderId.equals(record.key())) {
                        found.add(json.readTree(record.value()));
                    }
                });
            }
            return found;
        }
    }
}
