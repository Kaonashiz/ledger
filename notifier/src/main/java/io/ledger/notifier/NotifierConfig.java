package io.ledger.notifier;

import io.ledger.common.JsonSerde;
import io.ledger.common.Topics;
import io.ledger.common.event.LedgerEvent;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Configuration(proxyBeanMethods = false)
@SuppressWarnings({"unchecked", "rawtypes"})
class NotifierConfig {

    @Bean
    DefaultKafkaConsumerFactoryCustomizer jsonDeserializers() {
        return factory -> {
            var f = (DefaultKafkaConsumerFactory<String, LedgerEvent>) (DefaultKafkaConsumerFactory) factory;
            f.setKeyDeserializer(new StringDeserializer());
            // registro ilegível não trava o poll: vira DeserializationException e cai no error handler abaixo
            f.setValueDeserializer(new org.springframework.kafka.support.serializer.ErrorHandlingDeserializer<>(
                    new JsonSerde<>(LedgerEvent.class).deserializer()));
        };
    }

    /** Ilegível vai direto para a DLQ (não adianta repetir); outras falhas tentam mais 9 vezes antes. */
    @Bean
    org.springframework.kafka.listener.DefaultErrorHandler errorHandler(
            org.springframework.kafka.core.ProducerFactory<?, ?> producerFactory) {
        return new org.springframework.kafka.listener.DefaultErrorHandler(EventsDeadLetter.recoverer(producerFactory),
                new org.springframework.util.backoff.FixedBackOff(500, 9));
    }

    @Bean
    DefaultKafkaProducerFactoryCustomizer jsonSerializers() {
        Serializer<Object> json = (Serializer) new JsonSerde<>(Object.class).serializer();
        return factory -> {
            var f = (DefaultKafkaProducerFactory<String, Object>) (DefaultKafkaProducerFactory) factory;
            f.setKeySerializer(new StringSerializer());
            f.setValueSerializer(json);
        };
    }

    @Bean
    CachedSubscriptions cachedSubscriptions(SubscriptionRepository repository) {
        return new CachedSubscriptions(repository::findByEventType, java.time.Clock.systemUTC(), Duration.ofSeconds(5));
    }

    @Bean
    UrlGuard urlGuard(@org.springframework.beans.factory.annotation.Value("${ledger.webhooks.allowed-hosts:}")
                      java.util.Set<String> allowedHosts) {
        return new UrlGuard(allowedHosts.stream().filter(h -> !h.isBlank()).collect(java.util.stream.Collectors.toSet()));
    }

    @Bean
    WebhookSender webhookSender(KafkaTemplate<String, Object> kafka, UrlGuard guard) {
        WebhookSender.DlqPublisher dlq = deadLetter -> {
            try {
                kafka.send(Topics.WEBHOOK_DLQ, deadLetter.subscriptionId().toString(), deadLetter)
                        .get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException("Falha ao publicar na DLQ", e);
            }
        };
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        return new WebhookSender(http, dlq, d -> Thread.sleep(d.toMillis()), WebhookSender.DEFAULT_BACKOFF, guard,
                java.time.Clock.systemUTC());
    }
}
