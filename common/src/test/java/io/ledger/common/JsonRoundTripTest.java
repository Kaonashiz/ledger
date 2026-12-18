package io.ledger.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.ledger.common.command.Command;
import io.ledger.common.event.LedgerEvent;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class JsonRoundTripTest {
    private final ObjectMapper mapper = LedgerJson.mapper();

    @Test
    void commandsRoundTrip() throws Exception {
        for (Command c : Fixtures.commands()) {
            String json = mapper.writeValueAsString(c);
            assertThat(json).contains("\"type\":\"" + c.getClass().getSimpleName() + "\"");
            assertThat(mapper.readValue(json, Command.class)).isEqualTo(c);
        }
    }

    @Test
    void eventsRoundTrip() throws Exception {
        for (LedgerEvent e : Fixtures.events()) {
            String json = mapper.writeValueAsString(e);
            assertThat(json).contains("\"type\":\"" + e.getClass().getSimpleName() + "\"");
            assertThat(json).doesNotContain("entries");
            assertThat(mapper.readValue(json, LedgerEvent.class)).isEqualTo(e);
        }
    }

    @Test
    void serdeRoundTrip() {
        try (var serde = new JsonSerde<>(LedgerEvent.class)) {
            LedgerEvent e = Fixtures.events().get(3);
            byte[] bytes = serde.serializer().serialize(Topics.EVENTS, e);
            assertThat(serde.deserializer().deserialize(Topics.EVENTS, bytes)).isEqualTo(e);
            assertThat(serde.deserializer().deserialize(Topics.EVENTS, null)).isNull();
        }
    }
}
