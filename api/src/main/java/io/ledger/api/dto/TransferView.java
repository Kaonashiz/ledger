package io.ledger.api.dto;

import java.util.UUID;

public record TransferView(UUID id, String source, String destination, long amount, String status, String reason) {
}
