package io.ledger.common.command;

import java.util.UUID;

public record RefundTransfer(UUID commandId, UUID transferId, String source, String destination, long amount,
                             String reason) implements Command {
    @Override
    public String targetAccount() {
        return source;
    }
}
