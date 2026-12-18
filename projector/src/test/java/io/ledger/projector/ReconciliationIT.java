package io.ledger.projector;

import io.ledger.common.event.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ReconciliationIT extends PostgresTestBase {
    private static final Instant NOW = Instant.now();

    @Autowired
    EventProjector projector;
    @Autowired
    ReconciliationService reconciliation;

    private UUID healthyLedgerWithPendingDebit() {
        projector.apply(new AccountOpened(UUID.randomUUID(), "A", NOW));
        projector.apply(new AccountOpened(UUID.randomUUID(), "B", NOW));
        projector.apply(new Deposited(UUID.randomUUID(), "A", NOW, UUID.randomUUID(), 5000));
        UUID done = UUID.randomUUID();
        projector.apply(new TransferDebited(UUID.randomUUID(), "A", NOW, done, "A", "B", 1000));
        projector.apply(new TransferCredited(UUID.randomUUID(), "B", NOW, done, "A", "B", 1000));
        UUID pending = UUID.randomUUID();
        projector.apply(new TransferDebited(UUID.randomUUID(), "A", NOW, pending, "A", "B", 1500));
        return pending;
    }

    @Test
    void healthyLedgerIsOk() {
        healthyLedgerWithPendingDebit();
        ReconciliationReport report = reconciliation.run();
        assertThat(report.problems()).isEmpty();
        assertThat(report.ok()).isTrue();
    }

    @Test
    void tamperedBalanceDetected() {
        healthyLedgerWithPendingDebit();
        jdbc.sql("update readmodel.accounts set balance = balance + 1 where id = 'A'").update();
        ReconciliationReport report = reconciliation.run();
        assertThat(report.ok()).isFalse();
        assertThat(report.problems()).anyMatch(p -> p.contains("A"));
    }

    @Test
    void stuckTransitDetected() {
        UUID pending = healthyLedgerWithPendingDebit();
        jdbc.sql("update readmodel.transfers set status = 'COMPLETED', updated_at = now() - interval '1 minute' where id = ?")
                .param(pending).update();
        ReconciliationReport report = reconciliation.run();
        assertThat(report.ok()).isFalse();
        assertThat(report.problems()).anyMatch(p -> p.contains(pending.toString()));
    }

    @Test
    void recentTransferIgnored() {
        UUID pending = healthyLedgerWithPendingDebit();
        jdbc.sql("update readmodel.transfers set status = 'COMPLETED', updated_at = now() where id = ?")
                .param(pending).update();
        assertThat(reconciliation.run().ok()).isTrue();
    }
}
