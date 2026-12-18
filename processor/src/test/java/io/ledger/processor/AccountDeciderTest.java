package io.ledger.processor;

import io.ledger.common.Ids;
import io.ledger.common.command.*;
import io.ledger.common.event.*;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static io.ledger.common.event.LedgerEvent.Reasons.*;
import static org.assertj.core.api.Assertions.assertThat;

class AccountDeciderTest {
    private static final Instant NOW = Instant.parse("2026-12-18T12:00:00Z");
    private final AccountDecider decider = new AccountDecider(Clock.fixed(NOW, ZoneOffset.UTC));
    private final UUID cmdId = UUID.randomUUID();
    private final UUID tx = UUID.randomUUID();

    private static AccountState acc(String id, long balance) {
        return new AccountState(id, balance);
    }

    @Test
    void openNewAccount() {
        Decision d = decider.decide(null, new OpenAccount(cmdId, "A"));
        assertThat(d.newState()).isEqualTo(acc("A", 0));
        assertThat(d.events()).containsExactly(new AccountOpened(Ids.derive(cmdId.toString(), "event"), "A", NOW));
        assertThat(d.followUps()).isEmpty();
    }

    @Test
    void openExistingIsNoop() {
        Decision d = decider.decide(acc("A", 10), new OpenAccount(cmdId, "A"));
        assertThat(d.newState()).isNull();
        assertThat(d.events()).isEmpty();
    }

    @Test
    void depositCredits() {
        Decision d = decider.decide(acc("A", 0), new Deposit(cmdId, tx, "A", 1500));
        assertThat(d.newState()).isEqualTo(acc("A", 1500));
        assertThat(d.events()).singleElement().isInstanceOf(Deposited.class);
    }

    @Test
    void depositToUnknownRejected() {
        Decision d = decider.decide(null, new Deposit(cmdId, tx, "A", 1500));
        assertThat(d.newState()).isNull();
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(DepositRejected.class,
                e -> assertThat(e.reason()).isEqualTo(ACCOUNT_NOT_FOUND));
    }

    @Test
    void depositOverflowRejected() {
        Decision d = decider.decide(acc("A", Long.MAX_VALUE - 10), new Deposit(cmdId, tx, "A", 100));
        assertThat(d.newState()).isNull();
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(DepositRejected.class,
                e -> assertThat(e.reason()).isEqualTo(BALANCE_OVERFLOW));
    }

    @Test
    void invalidAmountRejected() {
        assertThat(decider.decide(acc("A", 0), new Deposit(cmdId, tx, "A", 0)).events())
                .singleElement().isInstanceOfSatisfying(DepositRejected.class,
                        e -> assertThat(e.reason()).isEqualTo(INVALID_AMOUNT));
        Decision d = decider.decide(acc("A", 100), new DebitForTransfer(cmdId, tx, "A", "B", -5));
        assertThat(d.newState()).isNull();
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(TransferDebitRejected.class,
                e -> assertThat(e.reason()).isEqualTo(INVALID_AMOUNT));
    }

    @Test
    void debitWithFunds() {
        Decision d = decider.decide(acc("A", 2000), new DebitForTransfer(cmdId, tx, "A", "B", 1500));
        assertThat(d.newState()).isEqualTo(acc("A", 500));
        assertThat(d.events()).singleElement().isInstanceOf(TransferDebited.class);
        assertThat(d.followUps()).containsExactly(
                new CreditForTransfer(Ids.derive(tx.toString(), "credit"), tx, "A", "B", 1500));
    }

    @Test
    void debitInsufficient() {
        Decision d = decider.decide(acc("A", 1000), new DebitForTransfer(cmdId, tx, "A", "B", 1500));
        assertThat(d.newState()).isNull();
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(TransferDebitRejected.class,
                e -> assertThat(e.reason()).isEqualTo(INSUFFICIENT_FUNDS));
        assertThat(d.followUps()).isEmpty();
    }

    @Test
    void debitUnknownSource() {
        Decision d = decider.decide(null, new DebitForTransfer(cmdId, tx, "A", "B", 1500));
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(TransferDebitRejected.class,
                e -> assertThat(e.reason()).isEqualTo(ACCOUNT_NOT_FOUND));
    }

    @Test
    void creditKnown() {
        Decision d = decider.decide(acc("B", 0), new CreditForTransfer(cmdId, tx, "A", "B", 1500));
        assertThat(d.newState()).isEqualTo(acc("B", 1500));
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(TransferCredited.class,
                e -> assertThat(e.accountId()).isEqualTo("B"));
    }

    @Test
    void creditUnknownTriggersRefund() {
        Decision d = decider.decide(null, new CreditForTransfer(cmdId, tx, "A", "B", 1500));
        assertThat(d.events()).singleElement().isInstanceOfSatisfying(TransferCreditRejected.class,
                e -> assertThat(e.reason()).isEqualTo(ACCOUNT_NOT_FOUND));
        assertThat(d.followUps()).containsExactly(
                new RefundTransfer(Ids.derive(tx.toString(), "refund"), tx, "A", "B", 1500, ACCOUNT_NOT_FOUND));
        assertThat(d.followUps().get(0).targetAccount()).isEqualTo("A");
    }

    @Test
    void creditOverflowTriggersRefund() {
        Decision d = decider.decide(acc("B", Long.MAX_VALUE), new CreditForTransfer(cmdId, tx, "A", "B", 1));
        assertThat(d.newState()).isNull();
        assertThat(d.followUps()).singleElement().isInstanceOf(RefundTransfer.class);
    }

    @Test
    void refundRestoresSource() {
        Decision d = decider.decide(acc("A", 500),
                new RefundTransfer(cmdId, tx, "A", "B", 1500, ACCOUNT_NOT_FOUND));
        assertThat(d.newState()).isEqualTo(acc("A", 2000));
        assertThat(d.events()).singleElement().isInstanceOf(TransferRefunded.class);
    }
}
