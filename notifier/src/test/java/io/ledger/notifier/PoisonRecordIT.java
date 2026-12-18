package io.ledger.notifier;

import com.github.tomakehurst.wiremock.WireMockServer;
import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import io.ledger.common.event.Deposited;
import io.ledger.common.event.LedgerEvent;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;

/** Um registro que não desserializa não pode travar a partição: vai para a DLQ e o consumo segue. */
@SpringBootTest(properties = "ledger.webhooks.allowed-hosts=localhost")
class PoisonRecordIT {
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withInitScript("notifier-schema.sql");
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");
    static final WireMockServer RECEIVER = new WireMockServer(options().dynamicPort());

    static {
        POSTGRES.start();
        KAFKA.start();
        RECEIVER.start();
        RECEIVER.stubFor(post("/hook").willReturn(ok()));
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(Topics.EVENTS, 1, (short) 1),
                    new NewTopic(Topics.EVENTS_DLQ, 1, (short) 1),
                    new NewTopic(Topics.WEBHOOK_DLQ, 1, (short) 1))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @AfterAll
    static void stopReceiver() {
        RECEIVER.stop();
    }

    @Autowired
    JdbcClient jdbc;

    @Test
    void poisonRecordGoesToDlqAndConsumptionContinues() throws Exception {
        jdbc.sql("insert into api.webhook_subscriptions (id, url, secret, event_types) values (?, ?, 's', ?)")
                .params(UUID.randomUUID(), "http://localhost:" + RECEIVER.port() + "/hook",
                        new String[]{"deposit.completed"})
                .update();
        byte[] valid = new JsonSerde<>(LedgerEvent.class).serializer().serialize(Topics.EVENTS,
                new Deposited(UUID.randomUUID(), "A", Instant.now(), UUID.randomUUID(), 100));
        try (var producer = new KafkaProducer<>(Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()),
                new StringSerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(Topics.EVENTS, "A", "not json".getBytes(StandardCharsets.UTF_8))).get();
            producer.send(new ProducerRecord<>(Topics.EVENTS, "A", valid)).get();
        }

        long deadline = System.currentTimeMillis() + 60_000;
        while (RECEIVER.findAll(postRequestedFor(urlEqualTo("/hook"))).isEmpty()
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(250);
        }
        assertThat(RECEIVER.findAll(postRequestedFor(urlEqualTo("/hook"))))
                .as("webhook do evento válido depois do ilegível foi entregue").hasSize(1);

        try (var consumer = new KafkaConsumer<>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlq-check-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
                new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(Topics.EVENTS_DLQ));
            String found = null;
            while (found == null && System.currentTimeMillis() < deadline + 30_000) {
                for (var rec : consumer.poll(Duration.ofMillis(500))) {
                    found = new String(rec.value(), StandardCharsets.UTF_8);
                }
            }
            assertThat(found).isEqualTo("not json");
        }
    }
}
