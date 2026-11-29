package com.thiago.orders.e2e;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The same pieces as compose.yaml, started from the jars that this build has just packaged. */
final class Stack implements AutoCloseable {

    private final Network network = Network.newNetwork();

    final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0")
            .withNetwork(network)
            .withListener("kafka:19092")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    private final PostgreSQLContainer orderDb = database("orders");
    private final PostgreSQLContainer paymentDb = database("payments");
    private final PostgreSQLContainer notificationDb = database("notifications");

    final GenericContainer<?> orderService = service("order-service", 8081, "orders");
    final GenericContainer<?> paymentService = service("payment-service", 8082, "payments");
    final GenericContainer<?> notificationService = service("notification-service", 8083, "notifications");

    void start() {
        kafka.start();
        orderDb.start();
        paymentDb.start();
        notificationDb.start();
        orderService.start();
        paymentService.start();
        notificationService.start();
    }

    private PostgreSQLContainer database(String name) {
        return new PostgreSQLContainer("postgres:17-alpine")
                .withDatabaseName(name)
                .withUsername(name)
                .withPassword("e2e")
                .withNetwork(network)
                .withNetworkAliases(name + "-db");
    }

    private GenericContainer<?> service(String name, int port, String database) {
        Path jar = Path.of("..", name, "target", name + ".jar").toAbsolutePath().normalize();
        if (!Files.exists(jar)) {
            throw new IllegalStateException(jar + " is missing: run ./mvnw verify from the project root");
        }
        var image = new ImageFromDockerfile()
                .withFileFromPath("app.jar", jar)
                .withDockerfileFromBuilder(dockerfile -> dockerfile
                        .from("eclipse-temurin:21-jre-alpine")
                        .copy("app.jar", "/app.jar")
                        .entryPoint("java", "-jar", "/app.jar")
                        .build());
        return new GenericContainer<>(image)
                .withNetwork(network)
                .withExposedPorts(port)
                .withEnv("SPRING_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
                .withEnv("SPRING_DATASOURCE_URL", "jdbc:postgresql://" + database + "-db:5432/" + database)
                .withEnv("DB_PASSWORD", "e2e")
                .waitingFor(Wait.forHttp("/actuator/health").withStartupTimeout(Duration.ofMinutes(2)));
    }

    @Override
    public void close() {
        notificationService.stop();
        paymentService.stop();
        orderService.stop();
        notificationDb.stop();
        paymentDb.stop();
        orderDb.stop();
        kafka.stop();
        network.close();
    }
}
