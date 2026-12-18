package io.ledger.projector;

import io.ledger.common.event.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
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
}
