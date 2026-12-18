package io.ledger.projector;

import io.ledger.common.Topics;
import io.ledger.common.event.LedgerEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;

/** Consome em lote (até max.poll.records) e projeta cada lote numa transação. */
@Component
class EventListener {
    private final EventProjector projector;
    private final SagaLatencyRecorder sagaLatency;

    EventListener(EventProjector projector, SagaLatencyRecorder sagaLatency) {
        this.projector = projector;
        this.sagaLatency = sagaLatency;
    }

    @KafkaListener(topics = Topics.EVENTS, groupId = "projector", batch = "true")
    void on(List<LedgerEvent> events) {
        List<LedgerEvent> batch = events.stream().filter(Objects::nonNull).toList();
        if (!batch.isEmpty()) {
            projector.applyBatch(batch).forEach(sagaLatency::record);
        }
    }
}
