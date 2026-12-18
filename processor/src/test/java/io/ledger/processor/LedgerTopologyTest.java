package io.ledger.processor;

import io.ledger.common.Entry;
import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import io.ledger.common.command.*;
import io.ledger.common.event.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class LedgerTopologyTest {
    private TopologyTestDriver driver;
    private TestInputTopic<String, Command> commands;
    private TestOutputTopic<String, LedgerEvent> events;
    private KeyValueStore<String, AccountState> accounts;

    @BeforeEach
    void setUp() {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);
        var topology = LedgerTopology.build(new AccountDecider(Clock.systemUTC()), new SimpleMeterRegistry());
        driver = new TopologyTestDriver(topology, props);
        commands = driver.createInputTopic(Topics.COMMANDS, Serdes.String().serializer(),
                new JsonSerde<>(Command.class).serializer());
        events = driver.createOutputTopic(Topics.EVENTS, Serdes.String().deserializer(),
                new JsonSerde<>(LedgerEvent.class).deserializer());
        accounts = driver.getKeyValueStore(LedgerTopology.ACCOUNTS_STORE);
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    private void send(Command c) {
        commands.pipeInput(c.targetAccount(), c);
    }

    private void openAndFund(String id, long amount) {
        send(new OpenAccount(UUID.randomUUID(), id));
        if (amount > 0) {
            send(new Deposit(UUID.randomUUID(), UUID.randomUUID(), id, amount));
        }
    }

    @Test
    void transferHappyPath() {
        openAndFund("A", 2000);
        openAndFund("B", 0);
        events.readValuesToList();

        send(new DebitForTransfer(UUID.randomUUID(), UUID.randomUUID(), "A", "B", 1500));

        var out = events.readKeyValuesToList();
        assertThat(out).extracting(kv -> kv.value.getClass().getSimpleName())
                .containsExactly("TransferDebited", "TransferCredited");
        assertThat(out).extracting(kv -> kv.key).containsExactly("A", "B");
        assertThat(accounts.get("A").balance()).isEqualTo(500);
        assertThat(accounts.get("B").balance()).isEqualTo(1500);
    }

    @Test
    void transferToUnknownIsRefunded() {
        openAndFund("A", 2000);
        events.readValuesToList();

        send(new DebitForTransfer(UUID.randomUUID(), UUID.randomUUID(), "A", "ZZZ", 1500));

        assertThat(events.readValuesToList()).extracting(e -> e.getClass().getSimpleName())
                .containsExactly("TransferDebited", "TransferCreditRejected", "TransferRefunded");
        assertThat(accounts.get("A").balance()).isEqualTo(2000);
        assertThat(accounts.get("ZZZ")).isNull();
    }

    @Test
    void duplicateCommandIgnored() {
        send(new OpenAccount(UUID.randomUUID(), "A"));
        var deposit = new Deposit(UUID.randomUUID(), UUID.randomUUID(), "A", 1500);
        send(deposit);
        send(deposit);

        assertThat(events.readValuesToList()).filteredOn(Deposited.class::isInstance).hasSize(1);
        assertThat(accounts.get("A").balance()).isEqualTo(1500);
    }

    @Test
    void sumOfAllEntriesIsZero() {
        openAndFund("A", 5000);
        openAndFund("B", 100);
        send(new DebitForTransfer(UUID.randomUUID(), UUID.randomUUID(), "A", "B", 1500));
        send(new DebitForTransfer(UUID.randomUUID(), UUID.randomUUID(), "B", "A", 9999));
        send(new DebitForTransfer(UUID.randomUUID(), UUID.randomUUID(), "A", "ZZZ", 700));

        List<LedgerEvent> all = events.readValuesToList();
        assertThat(all).hasSizeGreaterThan(6);
        long sum = all.stream().flatMap(e -> e.entries().stream()).mapToLong(Entry::amount).sum();
        assertThat(sum).isZero();
        assertThat(accounts.get("A").balance() + accounts.get("B").balance()).isEqualTo(5100);
    }
}
