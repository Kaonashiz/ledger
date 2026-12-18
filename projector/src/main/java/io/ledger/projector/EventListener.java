package io.ledger.projector;

import io.ledger.common.Topics;
import io.ledger.common.event.LedgerEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class EventListener {
    private final EventProjector projector;

    EventListener(EventProjector projector) {
        this.projector = projector;
    }

    @KafkaListener(topics = Topics.EVENTS, groupId = "projector")
    void on(LedgerEvent event) {
        if (event != null) {
            projector.apply(event);
        }
    }
}
