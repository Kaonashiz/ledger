package io.ledger.api;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaDownIT extends ApiTestBase {

    private void pause() {
        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    private void unpause() {
        KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    /**
     * Um 503 não garante que o comando não foi entregue (o ack pode se perder ou o registro sair do buffer depois).
     * Por isso a chave fica gravada "em dúvida": o mesmo corpo pode ser reenviado, um corpo diferente não.
     */
    @Test
    void publishFailureLeavesKeyInDoubt() {
        var body = Map.of("source", "A", "destination", "B", "amount", 100);
        post("/transfers", "k-warmup", body); // garante metadados do produtor em cache
        pause();
        try {
            assertThat(post("/transfers", "k-down", body).getStatusCode().value()).isEqualTo(503);
            assertThat(jdbc.sql("select count(*) from api.idempotency_keys where key = 'k-down' and status is null")
                    .query(Long.class).single()).isEqualTo(1);
            var otherBody = Map.of("source", "A", "destination", "B", "amount", 200);
            assertThat(post("/transfers", "k-down", otherBody).getStatusCode().value()).isEqualTo(422);
        } finally {
            unpause();
        }
        var retry = post("/transfers", "k-down", body);
        assertThat(retry.getStatusCode().value()).isEqualTo(202);
        assertThat(post("/transfers", "k-down", body).getBody()).isEqualTo(retry.getBody());
    }

    /** Com o Kafka fora, os POSTs não podem segurar conexões do banco: as consultas continuam respondendo. */
    @Test
    void readsKeepWorkingWhileKafkaIsDown() throws Exception {
        post("/transfers", "k-warmup-2", Map.of("source", "A", "destination", "B", "amount", 1));
        pause();
        try (var pool = Executors.newFixedThreadPool(15)) {
            List<Future<?>> posts = new ArrayList<>();
            for (int i = 0; i < 15; i++) {
                int n = i;
                posts.add(pool.submit(() -> post("/transfers", "k-slow-" + n,
                        Map.of("source", "A", "destination", "B", "amount", 1))));
            }
            Thread.sleep(500);
            Instant start = Instant.now();
            int status = http.getForEntity("/transfers/00000000-0000-0000-0000-000000000000", Map.class)
                    .getStatusCode().value();
            assertThat(status).isEqualTo(404);
            assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(2));
            for (Future<?> f : posts) {
                f.get();
            }
        } finally {
            unpause();
        }
    }
}
