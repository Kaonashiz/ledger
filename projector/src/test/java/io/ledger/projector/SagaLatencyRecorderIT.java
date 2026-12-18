package io.ledger.projector;

import io.ledger.common.event.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

class SagaLatencyRecorderIT extends PostgresTestBase {
    private static final Instant NOW = Instant.now();

    @Test
    void recordsTimeFromRequestToTerminalEvent() {
        jdbc.sql("create schema if not exists api").update();
        jdbc.sql("""
                create table if not exists api.transfer_requests (id uuid primary key, source text, destination text,
                amount bigint, created_at timestamptz not null default now())""").update();
        UUID tx = UUID.randomUUID();
        jdbc.sql("insert into api.transfer_requests (id, source, destination, amount, created_at) values (?, 'A', 'B', 1, now() - interval '2 seconds')")
                .param(tx).update();
        var meters = new SimpleMeterRegistry();
        var recorder = new SagaLatencyRecorder(jdbc, meters);

        recorder.record(new TransferCredited(UUID.randomUUID(), "B", NOW, tx, "A", "B", 1));
        recorder.record(new TransferDebited(UUID.randomUUID(), "A", NOW, tx, "A", "B", 1));

        var timer = meters.get("ledger.saga").tag("outcome", "COMPLETED").timer();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isGreaterThanOrEqualTo(2000);
    }

    @Test
    void unknownTransferIsIgnored() {
        var recorder = new SagaLatencyRecorder(jdbc, new SimpleMeterRegistry());
        assertThatCode(() -> recorder.record(new TransferRefunded(UUID.randomUUID(), "A", NOW, UUID.randomUUID(),
                "A", "B", 1, "X"))).doesNotThrowAnyException();
    }
}
