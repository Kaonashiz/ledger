package io.ledger.notifier;

import io.ledger.common.event.*;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class EventMapperTest {
    private static final Instant NOW = Instant.parse("2026-12-18T12:00:00Z");
    private final UUID id = UUID.randomUUID();
    private final UUID tx = UUID.randomUUID();

    private String typeOf(LedgerEvent e) {
        return EventMapper.map(e).map(PublicEvent::type).orElse(null);
    }

    @Test
    void depositCompleted() {
        var pub = EventMapper.map(new Deposited(id, "A", NOW, tx, 1500)).orElseThrow();
        assertThat(pub.type()).isEqualTo("deposit.completed");
        assertThat(pub.eventId()).isEqualTo(id);
        assertThat(pub.data()).containsEntry("accountId", "A").containsEntry("amount", 1500L);
    }

    @Test
    void transferMappings() {
        assertThat(typeOf(new TransferCredited(id, "B", NOW, tx, "A", "B", 1))).isEqualTo("transfer.completed");
        assertThat(typeOf(new TransferDebitRejected(id, "A", NOW, tx, "A", "B", 1, "INSUFFICIENT_FUNDS")))
                .isEqualTo("transfer.rejected");
        assertThat(typeOf(new TransferRefunded(id, "A", NOW, tx, "A", "B", 1, "ACCOUNT_NOT_FOUND")))
                .isEqualTo("transfer.failed");
    }

    @Test
    void transferDataIncludesReason() {
        var pub = EventMapper.map(new TransferRefunded(id, "A", NOW, tx, "A", "B", 1, "ACCOUNT_NOT_FOUND"))
                .orElseThrow();
        assertThat(pub.data()).containsEntry("transferId", tx).containsEntry("reason", "ACCOUNT_NOT_FOUND");
    }

    @Test
    void internalEventsNotPublished() {
        assertThat(EventMapper.map(new AccountOpened(id, "A", NOW))).isEmpty();
        assertThat(EventMapper.map(new TransferDebited(id, "A", NOW, tx, "A", "B", 1))).isEmpty();
        assertThat(EventMapper.map(new TransferCreditRejected(id, "B", NOW, tx, "A", "B", 1, "X"))).isEmpty();
    }
}
