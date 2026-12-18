package io.ledger.common.event;

import java.time.Instant;
import java.util.UUID;

public record DepositRejected(UUID eventId, String accountId, Instant occurredAt, UUID depositId, long amount,
                              String reason) implements LedgerEvent {
}
