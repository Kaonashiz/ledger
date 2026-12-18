package io.ledger.processor;

import io.ledger.common.command.Command;
import io.ledger.common.event.LedgerEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/** Escritor único por conta: lê o estado, decide, grava o estado e publica eventos e continuações. */
class CommandProcessor implements Processor<String, Command, String, Object> {
    private static final Logger log = LoggerFactory.getLogger(CommandProcessor.class);
    static final Duration DEDUPE_RETENTION = Duration.ofDays(7);

    private final AccountDecider decider;
    private final MeterRegistry meters;
    private ProcessorContext<String, Object> context;
    private KeyValueStore<String, AccountState> accounts;
    private KeyValueStore<String, Long> processed;

    CommandProcessor(AccountDecider decider, MeterRegistry meters) {
        this.decider = decider;
        this.meters = meters;
    }

    @Override
    public void init(ProcessorContext<String, Object> context) {
        this.context = context;
        this.accounts = context.getStateStore(LedgerTopology.ACCOUNTS_STORE);
        this.processed = context.getStateStore(LedgerTopology.PROCESSED_STORE);
        context.schedule(Duration.ofHours(1), PunctuationType.WALL_CLOCK_TIME, this::expireProcessed);
    }

    @Override
    public void process(Record<String, Command> record) {
        Command cmd = record.value();
        if (cmd == null) {
            return;
        }
        String type = cmd.getClass().getSimpleName();
        String commandKey = cmd.commandId().toString();
        if (processed.get(commandKey) != null) {
            count(type, "duplicate");
            return;
        }
        String accountId = cmd.targetAccount();
        Decision d = decider.decide(accounts.get(accountId), cmd);
        if (d.newState() != null) {
            accounts.put(accountId, d.newState());
        }
        processed.put(commandKey, record.timestamp());
        for (LedgerEvent e : d.events()) {
            context.forward(record.withKey(e.accountId()).withValue(e), LedgerTopology.EVENTS_SINK);
        }
        for (Command f : d.followUps()) {
            context.forward(record.withKey(f.targetAccount()).withValue(f), LedgerTopology.COMMANDS_SINK);
        }
        count(type, result(d));
    }

    private static String result(Decision d) {
        if (d.events().isEmpty()) {
            return "noop";
        }
        return d.events().getFirst().getClass().getSimpleName().endsWith("Rejected") ? "rejected" : "accepted";
    }

    private void count(String type, String result) {
        meters.counter("ledger_commands_total", "type", type, "result", result).increment();
    }

    private void expireProcessed(long now) {
        long cutoff = now - DEDUPE_RETENTION.toMillis();
        int removed = 0;
        try (var it = processed.all()) {
            while (it.hasNext()) {
                var kv = it.next();
                if (kv.value < cutoff) {
                    processed.delete(kv.key);
                    removed++;
                }
            }
        }
        if (removed > 0) {
            log.info("Removidos {} ids de comando expirados", removed);
        }
    }
}
