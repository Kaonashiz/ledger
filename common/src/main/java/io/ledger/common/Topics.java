package io.ledger.common;

public final class Topics {
    public static final String COMMANDS = "ledger.commands";
    public static final String EVENTS = "ledger.events";
    public static final String WEBHOOK_DLQ = "ledger.webhooks.dlq";
    /** Eventos que nenhum consumidor consegue ler (bytes originais preservados). */
    public static final String EVENTS_DLQ = "ledger.events.dlq";
    public static final int PARTITIONS = 6;

    private Topics() {
    }
}
