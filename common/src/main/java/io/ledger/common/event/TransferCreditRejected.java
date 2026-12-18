package io.ledger.common.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record TransferCreditRejected(UUID eventId, String accountId, Instant occurredAt, UUID transferId, String source,
                 String destination, long amount, String reason) implements LedgerEvent.TransferEvent {
}
