package io.ledger.common.event;

import java.time.Instant;
import java.util.UUID;

public record AccountOpened(UUID eventId, String accountId, Instant occurredAt) implements LedgerEvent {
}
