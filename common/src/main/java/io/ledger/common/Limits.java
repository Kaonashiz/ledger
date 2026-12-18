package io.ledger.common;

public final class Limits {
    /** Teto por operação, em centavos (10 bilhões de reais). */
    public static final long MAX_AMOUNT = 1_000_000_000_000L;

    private Limits() {
    }

    public static boolean isValidAmount(long amount) {
        return amount >= 1 && amount <= MAX_AMOUNT;
    }
}
