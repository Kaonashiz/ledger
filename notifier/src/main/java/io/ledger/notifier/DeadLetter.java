package io.ledger.notifier;

import java.util.UUID;

public record DeadLetter(UUID subscriptionId, PublicEvent event, String lastError) {
}
