package io.ledger.projector;

import io.ledger.common.Topics;
import io.ledger.common.event.LedgerEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Consome em lote (até max.poll.records) e projeta cada lote numa transação; ilegíveis vão para a DLQ. */
@Component
class EventListener {
    private static final LogAccessor LOG = new LogAccessor(EventListener.class);

    private final EventProjector projector;
    private final SagaLatencyRecorder sagaLatency;
    private final DeadLetterPublishingRecoverer deadLetter;

    EventListener(EventProjector projector, SagaLatencyRecorder sagaLatency, DeadLetterPublishingRecoverer deadLetter) {
        this.projector = projector;
        this.sagaLatency = sagaLatency;
        this.deadLetter = deadLetter;
    }

    @KafkaListener(topics = Topics.EVENTS, groupId = "projector", batch = "true")
    void on(List<ConsumerRecord<String, LedgerEvent>> records) {
        List<LedgerEvent> batch = records.stream().map(ConsumerRecord::value).filter(Objects::nonNull).toList();
        if (!batch.isEmpty()) {
            projector.applyBatch(batch).forEach(sagaLatency::record);
        }
        // depois do commit da projeção: se a DLQ falhar, o lote volta e a projeção (idempotente) não duplica nada
        List<ConsumerRecord<String, LedgerEvent>> unreadable = new ArrayList<>();
        for (var record : records) {
            if (record.value() == null && deserializationError(record) != null) {
                unreadable.add(record);
            }
        }
        for (var record : unreadable) {
            DeserializationException error = deserializationError(record);
            LOG.warn(() -> "Evento ilegível em " + record.topic() + "-" + record.partition() + "@" + record.offset()
                    + " enviado para " + Topics.EVENTS_DLQ + ": " + error.getMessage());
            deadLetter.accept(record, error);
        }
    }

    private static DeserializationException deserializationError(ConsumerRecord<?, ?> record) {
        return SerializationUtils.getExceptionFromHeader(record, SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, LOG);
    }
}
