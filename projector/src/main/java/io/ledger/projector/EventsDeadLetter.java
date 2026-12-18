package io.ledger.projector;

import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Publica em {@value Topics#EVENTS_DLQ} os eventos que não puderam ser processados: os ilegíveis vão com os bytes
 * originais, os demais em JSON. Headers kafka_dlt-* registram tópico, partição, offset e exceção de origem.
 */
final class EventsDeadLetter {
    private EventsDeadLetter() {
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static DeadLetterPublishingRecoverer recoverer(ProducerFactory<?, ?> autoConfigured) {
        Map<Class<?>, Serializer<?>> byType = new LinkedHashMap<>();
        byType.put(byte[].class, new ByteArraySerializer());
        byType.put(Object.class, new JsonSerde<>(Object.class).serializer());
        // reaproveita as propriedades auto-configuradas (endereço do broker etc.), só troca os serializadores
        var factory = new DefaultKafkaProducerFactory<Object, Object>(autoConfigured.getConfigurationProperties(),
                (Serializer) new StringSerializer(), new DelegatingByTypeSerializer(byType, true));
        // partição -1: o broker escolhe, então a DLQ não precisa ter o mesmo número de partições da origem
        return new DeadLetterPublishingRecoverer(new KafkaTemplate<>(factory),
                (record, ex) -> new TopicPartition(Topics.EVENTS_DLQ, -1));
    }
}
