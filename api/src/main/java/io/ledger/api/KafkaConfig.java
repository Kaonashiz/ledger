package io.ledger.api;

import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration(proxyBeanMethods = false)
class KafkaConfig {

    /** Mantém a fábrica auto-configurada (endereço, acks etc.) e só troca os serializadores. */
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    DefaultKafkaProducerFactoryCustomizer jsonSerializers() {
        Serializer<Object> json = (Serializer) new JsonSerde<>(Object.class).serializer();
        return factory -> {
            var f = (DefaultKafkaProducerFactory<String, Object>) (DefaultKafkaProducerFactory) factory;
            f.setKeySerializer(new StringSerializer());
            f.setValueSerializer(json);
        };
    }

    /** Garante os tópicos (6 partições) mesmo fora do docker compose, como nos testes. */
    @Bean
    KafkaAdmin.NewTopics ledgerTopics() {
        return new KafkaAdmin.NewTopics(
                topic(Topics.COMMANDS), topic(Topics.EVENTS), topic(Topics.EVENTS_DLQ), topic(Topics.WEBHOOK_DLQ));
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
