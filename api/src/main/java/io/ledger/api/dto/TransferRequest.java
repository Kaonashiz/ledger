package io.ledger.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record TransferRequest(@NotBlank String source, @NotBlank String destination, @NotNull Long amount) {
}
