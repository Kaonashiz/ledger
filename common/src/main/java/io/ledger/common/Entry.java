package io.ledger.common;

/** Uma linha de lançamento: valor em centavos, negativo = débito, positivo = crédito. */
public record Entry(String accountId, long amount) {
}
