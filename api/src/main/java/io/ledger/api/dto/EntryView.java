package io.ledger.api.dto;

import java.time.Instant;
import java.util.UUID;

public record EntryView(long id, UUID eventId, UUID transferId, long amount, Instant createdAt) {
}
