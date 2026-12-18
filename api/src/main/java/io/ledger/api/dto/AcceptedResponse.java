package io.ledger.api.dto;

import java.util.UUID;

public record AcceptedResponse(UUID id, String status) {
    public static AcceptedResponse pending(UUID id) {
        return new AcceptedResponse(id, "PENDING");
    }
}
