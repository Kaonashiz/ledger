package io.ledger.projector;

import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import io.ledger.common.event.AccountOpened;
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
import org.junit.jupiter.api.Test;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Um registro que não desserializa não pode travar a partição: vai para a DLQ e o consumo segue. */
@TestPropertySource(properties = "spring.kafka.listener.auto-startup=true")
class PoisonRecordIT extends PostgresTestBase {
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    static {
        KAFKA.start();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(Topics.EVENTS, 1, (short) 1),
                    new NewTopic(Topics.EVENTS_DLQ, 1, (short) 1))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void poisonRecordGoesToDlqAndConsumptionContinues() throws Exception {
        String account = "poison-" + UUID.randomUUID();
        byte[] valid = new JsonSerde<>(LedgerEvent.class).serializer()
                .serialize(Topics.EVENTS, new AccountOpened(UUID.randomUUID(), account, Instant.now()));
        try (var producer = new KafkaProducer<>(Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()),
                new StringSerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(Topics.EVENTS, account, "not json".getBytes(StandardCharsets.UTF_8))).get();
            producer.send(new ProducerRecord<>(Topics.EVENTS, account, valid)).get();
        }

        long deadline = System.currentTimeMillis() + 60_000;
        while (accountCount(account) == 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(250);
        }
        assertThat(accountCount(account)).as("evento válido depois do ilegível foi projetado").isEqualTo(1);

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

    private int accountCount(String id) {
        return jdbc.sql("select count(*) from readmodel.accounts where id = ?").param(id).query(Integer.class).single();
    }
}
