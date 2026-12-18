package io.ledger.common;

public final class SystemAccounts {
    /** Contrapartida de depósitos: dinheiro que entra no sistema. Pode ficar negativa. */
    public static final String EXTERNAL = "EXTERNAL";
    /** Dinheiro em trânsito entre o débito e o crédito de uma transferência. */
    public static final String TRANSIT = "TRANSIT";

    private SystemAccounts() {
    }

    public static boolean isSystem(String accountId) {
        return EXTERNAL.equals(accountId) || TRANSIT.equals(accountId);
    }
}
