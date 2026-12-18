package io.ledger.processor;

import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import io.ledger.common.command.Command;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.Stores;

/**
 * commands-source (ledger.commands) → command-processor → events-sink (ledger.events)
 *                                                       → commands-sink (ledger.commands, continuação da saga)
 */
public final class LedgerTopology {
    public static final String ACCOUNTS_STORE = "accounts";
    public static final String PROCESSED_STORE = "processed-commands";
    static final String EVENTS_SINK = "events-sink";
    static final String COMMANDS_SINK = "commands-sink";

    private LedgerTopology() {
    }

    @SuppressWarnings("unchecked")
    public static Topology build(AccountDecider decider, MeterRegistry meters) {
        Serializer<Object> json = (Serializer<Object>) (Serializer<?>) new JsonSerde<>(Object.class).serializer();
        var topology = new Topology();
        topology.addSource("commands-source", Serdes.String().deserializer(),
                new JsonSerde<>(Command.class).deserializer(), Topics.COMMANDS);
        topology.addProcessor("command-processor", () -> new CommandProcessor(decider, meters), "commands-source");
        topology.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(ACCOUNTS_STORE),
                Serdes.String(), new JsonSerde<>(AccountState.class)), "command-processor");
        topology.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(PROCESSED_STORE),
                Serdes.String(), Serdes.Long()), "command-processor");
        topology.addSink(EVENTS_SINK, Topics.EVENTS, Serdes.String().serializer(), json, "command-processor");
        topology.addSink(COMMANDS_SINK, Topics.COMMANDS, Serdes.String().serializer(), json, "command-processor");
        return topology;
    }
}
