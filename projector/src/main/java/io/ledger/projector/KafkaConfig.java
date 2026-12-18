package io.ledger.projector;

import io.ledger.common.JsonSerde;
import io.ledger.common.event.LedgerEvent;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration(proxyBeanMethods = false)
class KafkaConfig {

    /** Mantém a fábrica auto-configurada (endereço, grupo etc.) e só troca os desserializadores. */
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    DefaultKafkaConsumerFactoryCustomizer jsonDeserializers() {
        return factory -> {
            var f = (DefaultKafkaConsumerFactory<String, LedgerEvent>) (DefaultKafkaConsumerFactory) factory;
            f.setKeyDeserializer(new StringDeserializer());
            // registro ilegível chega como null (com a exceção num header) em vez de travar o poll
            f.setValueDeserializer(new ErrorHandlingDeserializer<>(new JsonSerde<>(LedgerEvent.class).deserializer()));
        };
    }

    /** Falha de banco: tenta de novo com backoff, sem nunca pular o evento (o saldo depende de todos). */
    @Bean
    DefaultErrorHandler errorHandler() {
        var backOff = new ExponentialBackOff(500, 2);
        backOff.setMaxInterval(10_000);
        return new DefaultErrorHandler(backOff);
    }

    @Bean
    DeadLetterPublishingRecoverer eventsDeadLetter(ProducerFactory<?, ?> producerFactory) {
        return EventsDeadLetter.recoverer(producerFactory);
    }
}
