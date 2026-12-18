package io.ledger.common.command;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.UUID;

@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(OpenAccount.class),
        @JsonSubTypes.Type(Deposit.class),
        @JsonSubTypes.Type(DebitForTransfer.class),
        @JsonSubTypes.Type(CreditForTransfer.class),
        @JsonSubTypes.Type(RefundTransfer.class)
})
public sealed interface Command
        permits OpenAccount, Deposit, DebitForTransfer, CreditForTransfer, RefundTransfer {

    UUID commandId();

    /** Conta cuja partição processa o comando (chave Kafka). */
    @JsonIgnore
    String targetAccount();
}
