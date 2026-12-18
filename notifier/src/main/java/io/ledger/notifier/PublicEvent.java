package io.ledger.notifier;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/** Evento público entregue nos webhooks. O receptor deduplica por eventId (entrega at-least-once). */
public record PublicEvent(UUID eventId, String type, Instant occurredAt, Map<String, Object> data) {
}
