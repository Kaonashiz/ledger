package io.ledger.processor;

import io.ledger.common.Ids;
import io.ledger.common.Limits;
import io.ledger.common.command.*;
import io.ledger.common.event.*;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static io.ledger.common.event.LedgerEvent.Reasons.*;

/**
 * Regras de negócio de uma conta, como função pura: (estado atual, comando) → decisão.
 * Roda sempre na partição da conta alvo, então nunca há duas decisões concorrentes para a mesma conta.
 */
public class AccountDecider {
    private final Clock clock;

    public AccountDecider(Clock clock) {
        this.clock = clock;
    }

    public Decision decide(AccountState current, Command cmd) {
        UUID eventId = Ids.derive(cmd.commandId().toString(), "event");
        Instant now = clock.instant();
        return switch (cmd) {
            case OpenAccount c -> current != null
                    ? Decision.noop()
                    : Decision.of(new AccountState(c.accountId(), 0), new AccountOpened(eventId, c.accountId(), now));
            case Deposit c -> deposit(current, c, eventId, now);
            case DebitForTransfer c -> debit(current, c, eventId, now);
            case CreditForTransfer c -> credit(current, c, eventId, now);
            case RefundTransfer c -> refund(current, c, eventId, now);
        };
    }

    private Decision deposit(AccountState current, Deposit c, UUID eventId, Instant now) {
        String reason = current == null ? ACCOUNT_NOT_FOUND
                : !Limits.isValidAmount(c.amount()) ? INVALID_AMOUNT
                : overflows(current.balance(), c.amount()) ? BALANCE_OVERFLOW
                : null;
        if (reason != null) {
            return Decision.of(null, new DepositRejected(eventId, c.accountId(), now, c.depositId(), c.amount(), reason));
        }
        return Decision.of(new AccountState(c.accountId(), current.balance() + c.amount()),
                new Deposited(eventId, c.accountId(), now, c.depositId(), c.amount()));
    }

    private Decision debit(AccountState current, DebitForTransfer c, UUID eventId, Instant now) {
        String reason = current == null ? ACCOUNT_NOT_FOUND
                : !Limits.isValidAmount(c.amount()) ? INVALID_AMOUNT
                : current.balance() < c.amount() ? INSUFFICIENT_FUNDS
                : null;
        if (reason != null) {
            return Decision.of(null, new TransferDebitRejected(eventId, c.source(), now, c.transferId(),
                    c.source(), c.destination(), c.amount(), reason));
        }
        var credit = new CreditForTransfer(Ids.derive(c.transferId().toString(), "credit"), c.transferId(),
                c.source(), c.destination(), c.amount());
        return new Decision(new AccountState(c.source(), current.balance() - c.amount()),
                List.of(new TransferDebited(eventId, c.source(), now, c.transferId(), c.source(),
                        c.destination(), c.amount())),
                List.of(credit));
    }

    private Decision credit(AccountState current, CreditForTransfer c, UUID eventId, Instant now) {
        String reason = current == null ? ACCOUNT_NOT_FOUND
                : overflows(current.balance(), c.amount()) ? BALANCE_OVERFLOW
                : null;
        if (reason != null) {
            var refund = new RefundTransfer(Ids.derive(c.transferId().toString(), "refund"), c.transferId(),
                    c.source(), c.destination(), c.amount(), reason);
            return new Decision(null,
                    List.of(new TransferCreditRejected(eventId, c.destination(), now, c.transferId(), c.source(),
                            c.destination(), c.amount(), reason)),
                    List.of(refund));
        }
        return Decision.of(new AccountState(c.destination(), current.balance() + c.amount()),
                new TransferCredited(eventId, c.destination(), now, c.transferId(), c.source(), c.destination(),
                        c.amount()));
    }

    private Decision refund(AccountState current, RefundTransfer c, UUID eventId, Instant now) {
        // A origem foi debitada nesta mesma partição, então a conta existe; o dinheiro precisa voltar.
        long base = current == null ? 0 : current.balance();
        return Decision.of(new AccountState(c.source(), Math.addExact(base, c.amount())),
                new TransferRefunded(eventId, c.source(), now, c.transferId(), c.source(), c.destination(),
                        c.amount(), c.reason()));
    }

    private static boolean overflows(long balance, long amount) {
        try {
            Math.addExact(balance, amount);
            return false;
        } catch (ArithmeticException e) {
            return true;
        }
    }
}
