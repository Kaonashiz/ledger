package io.ledger.api;

import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import io.ledger.common.command.Command;
import io.ledger.common.command.DebitForTransfer;
import io.ledger.common.command.Deposit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class CommandControllerIT extends ApiTestBase {

    private static Map<String, Object> transfer(String src, String dst, long amount) {
        return Map.of("source", src, "destination", dst, "amount", amount);
    }

    private List<ConsumerRecord<String, Command>> commandsWithId(UUID commandId) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        var found = new ArrayList<ConsumerRecord<String, Command>>();
        try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(),
                new JsonSerde<>(Command.class).deserializer())) {
            consumer.subscribe(List.of(Topics.COMMANDS));
            Instant deadline = Instant.now().plusSeconds(10);
            while (Instant.now().isBefore(deadline)) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    if (r.value().commandId().equals(commandId)) {
                        found.add(r);
                    }
                }
                if (!found.isEmpty() && Instant.now().isAfter(deadline.minusSeconds(7))) {
                    break;
                }
            }
        }
        return found;
    }

    @Test
    void transferAcceptedAndPublished() {
        var res = post("/transfers", "k-transfer-1", transfer("A", "B", 1500));
        assertThat(res.getStatusCode().value()).isEqualTo(202);
        assertThat(res.getBody()).containsEntry("status", "PENDING");
        UUID id = UUID.fromString((String) res.getBody().get("id"));

        var published = commandsWithId(CommandController.commandId("k-transfer-1", "transfer"));
        assertThat(published).hasSize(1);
        assertThat(published.get(0).key()).isEqualTo("A");
        assertThat(published.get(0).value()).isInstanceOfSatisfying(DebitForTransfer.class, c -> {
            assertThat(c.transferId()).isEqualTo(id);
            assertThat(c.amount()).isEqualTo(1500);
        });
    }

    @Test
    void depositPublished() {
        var res = post("/accounts/A/deposits", "k-dep-1", Map.of("amount", 700));
        assertThat(res.getStatusCode().value()).isEqualTo(202);
        var published = commandsWithId(CommandController.commandId("k-dep-1", "deposit"));
        assertThat(published).singleElement().satisfies(r -> {
            assertThat(r.key()).isEqualTo("A");
            assertThat(r.value()).isInstanceOf(Deposit.class);
        });
    }

    @Test
    void openAccountReturnsDeterministicId() {
        var first = post("/accounts", "k-open-1", Map.of());
        var again = post("/accounts", "k-open-1", Map.of());
        assertThat(first.getStatusCode().value()).isEqualTo(202);
        assertThat(again.getBody()).isEqualTo(first.getBody());
    }

    @Test
    void sameKeySameBodyReturnsSameResponse() {
        var first = post("/transfers", "k-same", transfer("A", "B", 100));
        var second = post("/transfers", "k-same", transfer("A", "B", 100));
        assertThat(second.getStatusCode().value()).isEqualTo(202);
        assertThat(second.getBody()).isEqualTo(first.getBody());
        assertThat(commandsWithId(CommandController.commandId("k-same", "transfer"))).hasSize(1);
    }

    @Test
    void sameKeyDifferentBody422() {
        post("/transfers", "k-diff", transfer("A", "B", 100));
        var res = post("/transfers", "k-diff", transfer("A", "B", 200));
        assertThat(res.getStatusCode().value()).isEqualTo(422);
    }

    @Test
    void concurrentSameKey() throws Exception {
        try (var pool = Executors.newFixedThreadPool(10)) {
            List<Callable<Map>> calls = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                calls.add(() -> {
                    var r = post("/transfers", "k-race", transfer("A", "B", 300));
                    assertThat(r.getStatusCode().value()).isEqualTo(202);
                    return r.getBody();
                });
            }
            var bodies = pool.invokeAll(calls).stream().map(f -> {
                try {
                    return f.get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).distinct().toList();
            assertThat(bodies).hasSize(1);
        }
        assertThat(jdbc.sql("select count(*) from api.idempotency_keys where key = 'k-race'")
                .query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void missingKey400() {
        assertThat(post("/transfers", null, transfer("A", "B", 100)).getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void amountZero400() {
        assertThat(post("/transfers", "k-z", transfer("A", "B", 0)).getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void negativeAmount400() {
        assertThat(post("/accounts/A/deposits", "k-n", Map.of("amount", -5)).getStatusCode().value())
                .isEqualTo(400);
    }

    @Test
    void amountAboveLimit400() {
        var res = post("/transfers", "k-big", transfer("A", "B", 1_000_000_000_001L));
        assertThat(res.getStatusCode().value()).isEqualTo(400);
        assertThat(res.getHeaders().getContentType().toString()).contains("problem+json");
    }

    @Test
    void sameAccount400() {
        assertThat(post("/transfers", "k-self", transfer("A", "A", 100)).getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void invalidJson400() {
        assertThat(post("/transfers", "k-json", "{not json").getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void fractionalAmount400() {
        var res = post("/transfers", "k-frac", Map.of("source", "A", "destination", "B", "amount", 100.99));
        assertThat(res.getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void stringAmount400() {
        assertThat(post("/accounts/A/deposits", "k-str", Map.of("amount", "100")).getStatusCode().value())
                .isEqualTo(400);
    }

    @Test
    void keyTooLong400() {
        var res = post("/transfers", "k".repeat(256), transfer("A", "B", 100));
        assertThat(res.getStatusCode().value()).isEqualTo(400);
        assertThat(res.getBody().get("detail").toString()).contains("255");
    }

    @Test
    void keyAtLimitAccepted() {
        assertThat(post("/transfers", "k".repeat(255), transfer("A", "B", 100)).getStatusCode().value()).isEqualTo(202);
    }

    @Test
    void webhookKeyIsValidatedToo() {
        var body = Map.of("url", "https://example.test/hook", "eventTypes", List.of("transfer.completed"));
        assertThat(post("/webhooks", "k".repeat(256), body).getStatusCode().value()).isEqualTo(400);
        assertThat(post("/webhooks", " ", body).getStatusCode().value()).isEqualTo(400);
    }
}
