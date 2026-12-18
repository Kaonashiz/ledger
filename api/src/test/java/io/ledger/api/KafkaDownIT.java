package io.ledger.api;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaDownIT extends ApiTestBase {

    @Test
    void kafkaDownReturns503AndKeyNotStored() {
        var body = Map.of("source", "A", "destination", "B", "amount", 100);
        post("/transfers", "k-warmup", body); // garante metadados do produtor em cache
        var docker = KAFKA.getDockerClient();
        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            var res = post("/transfers", "k-down", body);
            assertThat(res.getStatusCode().value()).isEqualTo(503);
            assertThat(jdbc.sql("select count(*) from api.idempotency_keys where key = 'k-down'")
                    .query(Long.class).single()).isZero();
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }
        assertThat(post("/transfers", "k-down", body).getStatusCode().value()).isEqualTo(202);
    }
}
