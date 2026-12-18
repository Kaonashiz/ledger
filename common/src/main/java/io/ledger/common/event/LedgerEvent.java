package io.ledger.common.event;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import io.ledger.common.Entry;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(AccountOpened.class),
        @JsonSubTypes.Type(Deposited.class),
        @JsonSubTypes.Type(DepositRejected.class),
        @JsonSubTypes.Type(TransferDebited.class),
        @JsonSubTypes.Type(TransferDebitRejected.class),
        @JsonSubTypes.Type(TransferCredited.class),
        @JsonSubTypes.Type(TransferCreditRejected.class),
        @JsonSubTypes.Type(TransferRefunded.class)
})
public sealed interface LedgerEvent
        permits AccountOpened, Deposited, DepositRejected, LedgerEvent.TransferEvent {

    UUID eventId();

    /** Conta à qual o evento pertence (chave Kafka). */
    String accountId();

    Instant occurredAt();

    /** Lançamentos do evento; a soma é sempre zero. */
    @JsonIgnore
    default List<Entry> entries() {
        return List.of();
    }

    /** Eventos que pertencem a uma transferência. */
    sealed interface TransferEvent extends LedgerEvent
            permits TransferDebited, TransferDebitRejected, TransferCredited, TransferCreditRejected,
            TransferRefunded {
        UUID transferId();

        String source();

        String destination();

        long amount();
    }

    final class Reasons {
        public static final String ACCOUNT_NOT_FOUND = "ACCOUNT_NOT_FOUND";
        public static final String INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS";
        public static final String INVALID_AMOUNT = "INVALID_AMOUNT";
        public static final String BALANCE_OVERFLOW = "BALANCE_OVERFLOW";

        private Reasons() {
        }
    }
}
