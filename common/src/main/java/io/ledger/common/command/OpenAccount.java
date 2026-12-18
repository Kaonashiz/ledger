package io.ledger.common.command;

import java.util.UUID;

public record OpenAccount(UUID commandId, String accountId) implements Command {
    @Override
    public String targetAccount() {
        return accountId;
    }
}
