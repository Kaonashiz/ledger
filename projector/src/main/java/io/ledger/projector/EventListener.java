package io.ledger.projector;

import io.ledger.common.Topics;
import io.ledger.common.event.LedgerEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class EventListener {
    private final EventProjector projector;
    private final SagaLatencyRecorder sagaLatency;

    EventListener(EventProjector projector, SagaLatencyRecorder sagaLatency) {
        this.projector = projector;
        this.sagaLatency = sagaLatency;
    }

    @KafkaListener(topics = Topics.EVENTS, groupId = "projector")
    void on(LedgerEvent event) {
        if (event != null) {
            if (projector.apply(event)) {
                sagaLatency.record(event);
            }
        }
    }
}
