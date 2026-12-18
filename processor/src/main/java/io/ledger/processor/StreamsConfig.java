package io.ledger.processor;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaStreamsMetrics;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;
import java.util.Properties;

@Configuration(proxyBeanMethods = false)
class StreamsConfig {

    @Bean
    AccountDecider accountDecider() {
        return new AccountDecider(Clock.systemUTC());
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    KafkaStreams kafkaStreams(AccountDecider decider, MeterRegistry meters,
                              @Value("${ledger.kafka.bootstrap}") String bootstrap,
                              @Value("${ledger.streams.state-dir}") String stateDir) {
        var props = new Properties();
        props.put(org.apache.kafka.streams.StreamsConfig.APPLICATION_ID_CONFIG, "ledger-processor");
        props.put(org.apache.kafka.streams.StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(org.apache.kafka.streams.StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                org.apache.kafka.streams.StreamsConfig.EXACTLY_ONCE_V2);
        props.put(org.apache.kafka.streams.StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        props.put(org.apache.kafka.streams.StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.put(org.apache.kafka.streams.StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class);
        var streams = new KafkaStreams(LedgerTopology.build(decider, meters), props);
        streams.setUncaughtExceptionHandler(e ->
                StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD);
        new KafkaStreamsMetrics(streams).bindTo(meters);
        return streams;
    }

    @Bean
    HealthIndicator kafkaStreamsHealth(KafkaStreams streams) {
        return () -> {
            var state = streams.state();
            boolean up = state == KafkaStreams.State.RUNNING || state == KafkaStreams.State.REBALANCING;
            return (up ? Health.up() : Health.down()).withDetail("state", state.name()).build();
        };
    }
}
