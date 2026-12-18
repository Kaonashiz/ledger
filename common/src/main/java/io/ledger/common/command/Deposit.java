package io.ledger.common.command;

import java.util.UUID;

public record Deposit(UUID commandId, UUID depositId, String accountId, long amount) implements Command {
    @Override
    public String targetAccount() {
        return accountId;
    }
}
