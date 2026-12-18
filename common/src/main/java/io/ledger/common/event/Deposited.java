package io.ledger.common.event;

import io.ledger.common.Entry;
import io.ledger.common.SystemAccounts;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record Deposited(UUID eventId, String accountId, Instant occurredAt, UUID depositId, long amount)
        implements LedgerEvent {
    @Override
    public List<Entry> entries() {
        return List.of(new Entry(SystemAccounts.EXTERNAL, -amount), new Entry(accountId, amount));
    }
}
