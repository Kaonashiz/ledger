package io.ledger.processor;

/** Estado de uma conta de cliente no processor. Existir no store = conta aberta. */
public record AccountState(String accountId, long balance) {
}
