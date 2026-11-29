package com.thiago.orders.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The three services together, seen only through their HTTP APIs and Kafka. */
class OrderFlowIT {

    /** After a service is killed, Kafka takes up to 45 s to give its partitions to the new one. */
    private static final Duration RECOVERY = Duration.ofSeconds(90);

    private static final Stack stack = new Stack();
    private static final HttpClient http = HttpClient.newHttpClient();
    private static final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    static void startStack() {
        stack.start();
    }

    @AfterAll
    static void stopStack() {
        stack.close();
    }

    @Test
    void confirmsAnAffordableOrderAndNotifiesTheCustomer() throws Exception {
        String id = placeOrder("24.95");

        awaitStatus(id, "CONFIRMED");
        awaitNotification(id, "Your order is confirmed");
    }

    @Test
    void cancelsAnOrderOverTheLimitAndNotifiesTheCustomer() throws Exception {
        String id = placeOrder("1000.01");

        awaitStatus(id, "CANCELLED");
        awaitNotification(id, "Your order was cancelled");
        assertThat(order(id).get("paymentFailureReason").asString()).isEqualTo("AMOUNT_OVER_LIMIT");
    }

    @Test
    void hasNoDoubleEffectWhenAnEventIsDeliveredAgain() throws Exception {
        String id = placeOrder("10.00");
        awaitStatus(id, "CONFIRMED");
        awaitNotification(id, "Your order is confirmed");
        String placed = messages("orders.placed", id).getFirst();

        send("orders.placed", id, placed);

        // payment-service answers again with the very same result, which the other two receive as a repeat.
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(messages("payments.results", id)).hasSize(2));
        assertThat(messages("payments.results", id).stream().distinct()).hasSize(1);
        awaitConsumed("order-service", "payments.results");
        awaitConsumed("notification-service", "payments.results");
        assertThat(order(id).get("status").asString()).isEqualTo("CONFIRMED");
        assertThat(notifications(id).size()).isEqualTo(1);
    }

    @Test
    void settlesAnOrderPlacedWhileThePaymentServiceIsDown() throws Exception {
        stack.paymentService.stop();
        String id;
        try {
            id = placeOrder("10.00");
            Awaitility.await().atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(messages("orders.placed", id)).hasSize(1));
            assertThat(order(id).get("status").asString()).isEqualTo("PENDING");
        } finally {
            stack.paymentService.start();
        }

        awaitStatus(id, "CONFIRMED");
        awaitNotification(id, "Your order is confirmed");
    }

    @Test
    void notifiesLaterWhenTheNotificationServiceIsDown() throws Exception {
        stack.notificationService.stop();
        String id;
        try {
            id = placeOrder("10.00");
            // The order does not depend on the notification.
            awaitStatus(id, "CONFIRMED");
        } finally {
            stack.notificationService.start();
        }

        awaitNotification(id, "Your order is confirmed");
    }

    private static String placeOrder(String unitPrice) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(url(stack.orderService, 8081, "/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"customerEmail": "ana@example.com",
                         "items": [{"product": "Keyboard", "quantity": 1, "unitPrice": %s}]}
                        """.formatted(unitPrice)))
                .build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
        return json.readTree(response.body()).get("id").asString();
    }

    private static JsonNode order(String id) throws IOException, InterruptedException {
        return getJson(url(stack.orderService, 8081, "/orders/" + id));
    }

    private static JsonNode notifications(String orderId) throws IOException, InterruptedException {
        return getJson(url(stack.notificationService, 8083, "/notifications?orderId=" + orderId));
    }

    private static JsonNode getJson(URI uri) throws IOException, InterruptedException {
        var response = http.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return json.readTree(response.body());
    }

    private static URI url(GenericContainer<?> service, int port, String path) {
        return URI.create("http://" + service.getHost() + ":" + service.getMappedPort(port) + path);
    }

    private static void awaitStatus(String id, String status) {
        Awaitility.await().atMost(RECOVERY)
                .untilAsserted(() -> assertThat(order(id).get("status").asString()).isEqualTo(status));
    }

    private static void awaitNotification(String orderId, String subject) {
        Awaitility.await().atMost(RECOVERY).untilAsserted(() -> {
            JsonNode found = notifications(orderId);
            assertThat(found.size()).isEqualTo(1);
            assertThat(found.get(0).get("subject").asString()).isEqualTo(subject);
        });
    }

    private static void send(String topic, String key, String value) throws InterruptedException, ExecutionException {
        Map<String, Object> config = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        try (var producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(topic, key, value)).get();
        }
    }

    /** Every message of the topic with this key. */
    private static List<String> messages(String topic, String key) {
        Map<String, Object> config =
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            var found = new ArrayList<String>();
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < end.get(partition))) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (key.equals(record.key())) {
                        found.add(record.value());
                    }
                });
            }
            return found;
        }
    }

    /** Waits until the consumer group has committed everything that is in the topic. */
    private static void awaitConsumed(String group, String topic) {
        Map<String, Object> config =
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, stack.kafka.getBootstrapServers());
        try (var admin = Admin.create(config)) {
            Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                Map<TopicPartition, OffsetAndMetadata> committed =
                        admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
                for (int number = 0; number < 3; number++) {
                    var partition = new TopicPartition(topic, number);
                    long end = admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                            .partitionResult(partition).get().offset();
                    var offset = committed.get(partition);
                    assertThat(offset == null ? 0 : offset.offset()).isEqualTo(end);
                }
            });
        }
    }
}
