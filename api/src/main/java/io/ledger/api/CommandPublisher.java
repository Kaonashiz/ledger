package io.ledger.api;

import io.ledger.common.Topics;
import io.ledger.common.command.Command;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Component
public class CommandPublisher {
    private final KafkaTemplate<String, Object> kafka;
    private final Duration timeout;

    public CommandPublisher(KafkaTemplate<String, Object> kafka,
                            @Value("${ledger.kafka.publish-timeout:5s}") Duration timeout) {
        this.kafka = kafka;
        this.timeout = timeout;
    }

    /** Publica e espera o ack do broker; chave = conta alvo, para cair na partição certa. */
    public void publish(Command command) {
        try {
            kafka.send(Topics.COMMANDS, command.targetAccount(), command)
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ApiExceptions.PublishFailed(e);
        } catch (Exception e) {
            throw new ApiExceptions.PublishFailed(e);
        }
    }
}
