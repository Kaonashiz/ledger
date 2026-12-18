package io.ledger.common;

import io.ledger.common.command.*;
import io.ledger.common.event.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

final class Fixtures {
    static final Instant NOW = Instant.parse("2026-12-18T12:00:00Z");
    static final UUID ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    static final UUID TX = UUID.fromString("00000000-0000-0000-0000-000000000002");

    static List<Command> commands() {
        return List.of(
                new OpenAccount(ID, "A"),
                new Deposit(ID, TX, "A", 1500),
                new DebitForTransfer(ID, TX, "A", "B", 1500),
                new CreditForTransfer(ID, TX, "A", "B", 1500),
                new RefundTransfer(ID, TX, "A", "B", 1500, LedgerEvent.Reasons.ACCOUNT_NOT_FOUND));
    }

    static List<LedgerEvent> events() {
        return List.of(
                new AccountOpened(ID, "A", NOW),
                new Deposited(ID, "A", NOW, TX, 1500),
                new DepositRejected(ID, "A", NOW, TX, 1500, LedgerEvent.Reasons.ACCOUNT_NOT_FOUND),
                new TransferDebited(ID, "A", NOW, TX, "A", "B", 1500),
                new TransferDebitRejected(ID, "A", NOW, TX, "A", "B", 1500, LedgerEvent.Reasons.INSUFFICIENT_FUNDS),
                new TransferCredited(ID, "B", NOW, TX, "A", "B", 1500),
                new TransferCreditRejected(ID, "B", NOW, TX, "A", "B", 1500, LedgerEvent.Reasons.ACCOUNT_NOT_FOUND),
                new TransferRefunded(ID, "A", NOW, TX, "A", "B", 1500, LedgerEvent.Reasons.ACCOUNT_NOT_FOUND));
    }
}
