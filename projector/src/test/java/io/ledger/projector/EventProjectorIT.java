package io.ledger.projector;

import io.ledger.common.event.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static io.ledger.common.event.LedgerEvent.Reasons.ACCOUNT_NOT_FOUND;
import static org.assertj.core.api.Assertions.assertThat;

class EventProjectorIT extends PostgresTestBase {
    private static final Instant NOW = Instant.parse("2026-12-18T12:00:00Z");

    @Autowired
    EventProjector projector;

    private void open(String id) {
        projector.apply(new AccountOpened(UUID.randomUUID(), id, NOW));
    }

    private void deposit(String id, long amount) {
        projector.apply(new Deposited(UUID.randomUUID(), id, NOW, UUID.randomUUID(), amount));
    }

    @Test
    void depositUpdatesBalances() {
        open("A");
        deposit("A", 1500);
        assertThat(balance("A")).isEqualTo(1500);
        assertThat(balance("EXTERNAL")).isEqualTo(-1500);
    }

    @Test
    void duplicateEventIgnored() {
        open("A");
        var d = new Deposited(UUID.randomUUID(), "A", NOW, UUID.randomUUID(), 1500);
        projector.apply(d);
        projector.apply(d);
        assertThat(balance("A")).isEqualTo(1500);
        assertThat(jdbc.sql("select count(*) from readmodel.entries").query(Long.class).single()).isEqualTo(2);
    }

    @Test
    void outOfOrderNeverRegresses() {
        open("A");
        open("B");
        deposit("A", 2000);
        UUID tx = UUID.randomUUID();
        projector.apply(new TransferCredited(UUID.randomUUID(), "B", NOW, tx, "A", "B", 1500));
        projector.apply(new TransferDebited(UUID.randomUUID(), "A", NOW, tx, "A", "B", 1500));
        assertThat(transferStatus(tx)).isEqualTo("COMPLETED");
        assertThat(balance("TRANSIT")).isZero();
        assertThat(balance("A")).isEqualTo(500);
        assertThat(balance("B")).isEqualTo(1500);
    }

    @Test
    void refundEndsFailed() {
        open("A");
        deposit("A", 2000);
        UUID tx = UUID.randomUUID();
        projector.apply(new TransferDebited(UUID.randomUUID(), "A", NOW, tx, "A", "ZZZ", 1500));
        assertThat(transferStatus(tx)).isEqualTo("PENDING");
        projector.apply(new TransferCreditRejected(UUID.randomUUID(), "ZZZ", NOW, tx, "A", "ZZZ", 1500,
                ACCOUNT_NOT_FOUND));
        projector.apply(new TransferRefunded(UUID.randomUUID(), "A", NOW, tx, "A", "ZZZ", 1500, ACCOUNT_NOT_FOUND));
        assertThat(transferStatus(tx)).isEqualTo("FAILED");
        assertThat(jdbc.sql("select reason from readmodel.transfers where id = ?").param(tx)
                .query(String.class).single()).isEqualTo(ACCOUNT_NOT_FOUND);
        assertThat(balance("A")).isEqualTo(2000);
        assertThat(balance("TRANSIT")).isZero();
    }

    @Test
    void rejectedTransferRecorded() {
        open("A");
        UUID tx = UUID.randomUUID();
        projector.apply(new TransferDebitRejected(UUID.randomUUID(), "A", NOW, tx, "A", "B", 1500,
                LedgerEvent.Reasons.INSUFFICIENT_FUNDS));
        assertThat(transferStatus(tx)).isEqualTo("REJECTED");
        assertThat(balance("A")).isZero();
    }

    @Test
    void globalSumZero() {
        open("A");
        open("B");
        deposit("A", 5000);
        UUID tx = UUID.randomUUID();
        projector.apply(new TransferDebited(UUID.randomUUID(), "A", NOW, tx, "A", "B", 1200));
        projector.apply(new TransferCredited(UUID.randomUUID(), "B", NOW, tx, "A", "B", 1200));
        assertThat(jdbc.sql("select coalesce(sum(amount),0) from readmodel.entries").query(Long.class).single())
                .isZero();
        assertThat(jdbc.sql("select sum(balance) from readmodel.accounts").query(Long.class).single()).isZero();
    }

    @Test
    void batchAppliesAllAndSkipsDuplicates() {
        var deposit = new Deposited(UUID.randomUUID(), "A", NOW, UUID.randomUUID(), 2000);
        projector.applyBatch(List.of(new AccountOpened(UUID.randomUUID(), "A", NOW), deposit));
        UUID tx = UUID.randomUUID();
        var applied = projector.applyBatch(List.of(
                new AccountOpened(UUID.randomUUID(), "B", NOW),
                deposit,
                new TransferCredited(UUID.randomUUID(), "B", NOW, tx, "A", "B", 1500),
                new TransferDebited(UUID.randomUUID(), "A", NOW, tx, "A", "B", 1500)));
        assertThat(applied).hasSize(3).doesNotContain(deposit);
        assertThat(balance("A")).isEqualTo(500);
        assertThat(balance("B")).isEqualTo(1500);
        assertThat(balance("TRANSIT")).isZero();
        assertThat(transferStatus(tx)).isEqualTo("COMPLETED");
    }

    @Test
    void duplicateInsideSameBatchAppliedOnce() {
        open("A");
        var d = new Deposited(UUID.randomUUID(), "A", NOW, UUID.randomUUID(), 700);
        assertThat(projector.applyBatch(List.of(d, d))).hasSize(1);
        assertThat(balance("A")).isEqualTo(700);
    }

    @Test
    void batchesMatchExpectedTotals() {
        open("A");
        open("B");
        deposit("A", 1_000_000);
        var rnd = new Random(42);
        List<LedgerEvent> events = new ArrayList<>();
        long movedToB = 0;
        for (int i = 0; i < 300; i++) {
            UUID tx = UUID.randomUUID();
            long amount = 1 + rnd.nextInt(1000);
            events.add(new TransferDebited(UUID.randomUUID(), "A", NOW, tx, "A", "B", amount));
            events.add(new TransferCredited(UUID.randomUUID(), "B", NOW, tx, "A", "B", amount));
            movedToB += amount;
        }
        java.util.Collections.shuffle(events, rnd);
        for (int i = 0; i < events.size(); i += 64) {
            projector.applyBatch(events.subList(i, Math.min(i + 64, events.size())));
        }
        assertThat(balance("B")).isEqualTo(movedToB);
        assertThat(balance("A")).isEqualTo(1_000_000 - movedToB);
        assertThat(balance("TRANSIT")).isZero();
        assertThat(jdbc.sql("select count(*) from readmodel.transfers where status = 'COMPLETED'")
                .query(Long.class).single()).isEqualTo(300);
    }
}
