package io.ledger.common;

import io.ledger.common.event.LedgerEvent;
import io.ledger.common.event.TransferDebited;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EventEntriesTest {
    @Test
    void everyEventEntriesSumToZero() {
        for (LedgerEvent e : Fixtures.events()) {
            assertThat(e.entries().stream().mapToLong(Entry::amount).sum())
                    .as(e.getClass().getSimpleName()).isZero();
        }
    }

    @Test
    void transferDebitedMovesToTransit() {
        var e = new TransferDebited(Fixtures.ID, "A", Fixtures.NOW, Fixtures.TX, "A", "B", 1500);
        assertThat(e.entries()).containsExactly(new Entry("A", -1500), new Entry(SystemAccounts.TRANSIT, 1500));
    }

    @Test
    void movementEventsHaveEntries() {
        long withEntries = Fixtures.events().stream().filter(e -> !e.entries().isEmpty()).count();
        assertThat(withEntries).isEqualTo(4);
    }
}
