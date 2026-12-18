package io.ledger.common.command;

import java.util.UUID;

public record DebitForTransfer(UUID commandId, UUID transferId, String source, String destination, long amount)
        implements Command {
    @Override
    public String targetAccount() {
        return source;
    }
}
