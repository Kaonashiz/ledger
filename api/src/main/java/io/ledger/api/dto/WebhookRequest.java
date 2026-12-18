package io.ledger.api.dto;

import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;

import java.util.List;

public record WebhookRequest(@Pattern(regexp = "https?://\\S+") @NotEmpty String url,
                             @NotEmpty List<@Pattern(regexp = "[a-z]+\\.[a-z]+") String> eventTypes) {
}
