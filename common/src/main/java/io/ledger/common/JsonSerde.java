package io.ledger.common;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;

/** Serde JSON (Jackson) para Kafka e Kafka Streams. */
public class JsonSerde<T> implements Serde<T> {
    private final Class<T> type;

    public JsonSerde(Class<T> type) {
        this.type = type;
    }

    @Override
    public Serializer<T> serializer() {
        return (topic, data) -> {
            if (data == null) {
                return null;
            }
            try {
                return LedgerJson.mapper().writeValueAsBytes(data);
            } catch (IOException e) {
                throw new SerializationException("Falha ao serializar " + type.getSimpleName(), e);
            }
        };
    }

    @Override
    public Deserializer<T> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return LedgerJson.mapper().readValue(bytes, type);
            } catch (IOException e) {
                throw new SerializationException("Falha ao desserializar " + type.getSimpleName(), e);
            }
        };
    }
}
