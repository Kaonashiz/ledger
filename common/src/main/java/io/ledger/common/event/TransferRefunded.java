package io.ledger.common.event;

import io.ledger.common.Entry;
import io.ledger.common.SystemAccounts;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record TransferRefunded(UUID eventId, String accountId, Instant occurredAt, UUID transferId, String source,
                 String destination, long amount, String reason) implements LedgerEvent.TransferEvent {

    @Override
    public List<Entry> entries() {
        return List.of(new Entry(SystemAccounts.TRANSIT, -amount), new Entry(source, amount));
    }
}
