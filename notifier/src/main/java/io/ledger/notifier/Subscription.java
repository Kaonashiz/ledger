package io.ledger.notifier;

import java.util.List;
import java.util.UUID;

public record Subscription(UUID id, String url, String secret, List<String> eventTypes) {
}
