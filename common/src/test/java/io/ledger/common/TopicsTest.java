package io.ledger.common;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TopicsTest {
    @Test
    void eventsDeadLetterTopic() {
        assertThat(Topics.EVENTS_DLQ).isEqualTo("ledger.events.dlq");
    }
}
