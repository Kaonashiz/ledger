package io.ledger.api.dto;

import jakarta.validation.constraints.NotNull;

public record DepositRequest(@NotNull Long amount) {
}
