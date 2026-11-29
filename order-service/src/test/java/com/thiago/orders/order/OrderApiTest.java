package com.thiago.orders.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.awaitility.Awaitility;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(properties = "consumer.retry.initial-delay=100ms")
@AutoConfigureMockMvc
@Testcontainers
class OrderApiTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    private static final String VALID_ORDER = """
            {"customerEmail": "ana@example.com",
             "items": [{"product": "Keyboard", "quantity": 2, "unitPrice": 24.95},
                       {"product": "Mouse", "quantity": 1, "unitPrice": 9.5}]}
            """;

    @Autowired
    private MockMvc mvc;

    @Autowired
    private JsonMapper json;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private KafkaTemplate<String, String> template;

    @Autowired
    private JdbcClient jdbc;

    @Test
    void storesTheOrderAndPublishesOneEvent() throws Exception {
        var response = mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_ORDER))
                .andExpect(status().isCreated())
                .andExpect(header().exists("Location"))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.totalAmount").value(59.40))
                .andReturn().getResponse();
        String id = json.readTree(response.getContentAsString()).get("id").asString();

        mvc.perform(get("/orders/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(2))
                .andExpect(jsonPath("$.items[0].product").value("Keyboard"));

        List<ConsumerRecord<String, String>> published = eventsWithKey(id);
        assertThat(published).hasSize(1);
        JsonNode event = json.readTree(published.getFirst().value());
        assertThat(event.get("orderId").asString()).isEqualTo(id);
        assertThat(event.get("eventId").asString()).isNotBlank();
        assertThat(event.get("occurredAt").asString()).endsWith("Z");
        assertThat(event.get("customerEmail").asString()).isEqualTo("ana@example.com");
        assertThat(event.get("totalAmount").decimalValue()).isEqualByComparingTo("59.40");
        assertThat(event.get("currency").asString()).isEqualTo("EUR");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"customerEmail\": \"not-an-email\", \"items\": [{\"product\": \"A\", \"quantity\": 1, \"unitPrice\": 1}]}",
            "{\"customerEmail\": \"ana@example.com\", \"items\": []}",
            "{\"customerEmail\": \"ana@example.com\", \"items\": [null]}",
            "{\"customerEmail\": \"ana@example.com\", \"items\": [{\"product\": \"A\", \"quantity\": 0, \"unitPrice\": 1}]}",
            "{\"customerEmail\": \"ana@example.com\", \"items\": [{\"product\": \"A\", \"quantity\": 1, \"unitPrice\": 1.005}]}",
            "not json"})
    void rejectsInvalidOrdersWithoutSavingThem(String body) throws Exception {
        long before = orders.count();

        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest());

        assertThat(orders.count()).isEqualTo(before);
    }

    @Test
    void answersNotFoundForAnUnknownOrder() throws Exception {
        mvc.perform(get("/orders/{id}", UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @Test
    void confirmsAPaidOrder() throws Exception {
        String id = placeOrder();

        paymentResult(id, "SUCCEEDED", "null");

        awaitStatus(id, OrderStatus.CONFIRMED);
        mvc.perform(get("/orders/{id}", id)).andExpect(jsonPath("$.paymentFailureReason").isEmpty());
    }

    @Test
    void cancelsADeclinedOrderAndIgnoresLaterResults() throws Exception {
        String id = placeOrder();

        paymentResult(id, "FAILED", "\"AMOUNT_OVER_LIMIT\"");
        awaitStatus(id, OrderStatus.CANCELLED);
        // The same key keeps these in one partition, so the marker is processed after the contradicting result.
        paymentResult(id, "SUCCEEDED", "null");
        String marker = placeOrder();
        paymentResult(id, marker, "SUCCEEDED", "null");
        awaitStatus(marker, OrderStatus.CONFIRMED);

        mvc.perform(get("/orders/{id}", id))
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.paymentFailureReason").value("AMOUNT_OVER_LIMIT"));
    }

    @Test
    void doesNotCancelAnOrderOnAResultItCannotUnderstand() throws Exception {
        String id = placeOrder();

        template.send(OrderTopics.PAYMENTS_RESULTS, id, "{\"orderId\": \"" + id + "\"}");
        template.send(OrderTopics.PAYMENTS_RESULTS, id, "not json");
        paymentResult(UUID.randomUUID().toString(), "SUCCEEDED", "null");
        paymentResult(id, "SUCCEEDED", "null");

        awaitStatus(id, OrderStatus.CONFIRMED);
    }

    private String placeOrder() throws Exception {
        var response = mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_ORDER))
                .andExpect(status().isCreated())
                .andReturn().getResponse();
        return json.readTree(response.getContentAsString()).get("id").asString();
    }

    private void paymentResult(String orderId, String status, String reason) {
        paymentResult(orderId, orderId, status, reason);
    }

    private void paymentResult(String key, String orderId, String status, String reason) {
        template.send(OrderTopics.PAYMENTS_RESULTS, key,
                "{\"orderId\": \"%s\", \"status\": \"%s\", \"reason\": %s}".formatted(orderId, status, reason));
    }

    private void awaitStatus(String id, OrderStatus expected) {
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(
                orders.findById(UUID.fromString(id)).orElseThrow().getStatus()).isEqualTo(expected));
    }

    @Test
    void keepsTheEventWhileKafkaIsDownAndSendsItAfterwards() throws Exception {
        String id;
        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            id = placeOrder();
            // Longer than the producer's delivery timeout, so nothing is left waiting in its memory.
            Thread.sleep(Duration.ofSeconds(12));
            assertThat(unsentEvents(id)).isEqualTo(1);
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        Awaitility.await().atMost(Duration.ofSeconds(40)).until(() -> unsentEvents(id) == 0);
        assertThat(eventsWithKey(id)).isNotEmpty();
    }

    @Test
    void movesAnUnreadableResultToTheDeadLetterTopic() {
        String key = UUID.randomUUID().toString();

        template.send(OrderTopics.PAYMENTS_RESULTS, key, "not json");

        assertThat(recordsWithKey(ConsumerErrorHandling.DEAD_LETTERS, key))
                .extracting(ConsumerRecord::value).containsExactly("not json");
    }

    private long unsentEvents(String orderId) {
        return jdbc.sql("select count(*) from outbox where message_key = ? and sent_at is null")
                .param(orderId).query(Long.class).single();
    }

    @Test
    void reportsUp() throws Exception {
        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    private List<ConsumerRecord<String, String>> eventsWithKey(String key) {
        return recordsWithKey(OrderTopics.ORDERS_PLACED, key);
    }

    private List<ConsumerRecord<String, String>> recordsWithKey(String topic, String key) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(topic));
            var found = new ArrayList<ConsumerRecord<String, String>>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (found.isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(record -> {
                    if (key.equals(record.key())) {
                        found.add(record);
                    }
                });
            }
            return found;
        }
    }
}
