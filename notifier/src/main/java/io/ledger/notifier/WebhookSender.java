package io.ledger.notifier;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.ledger.common.LedgerJson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

/** Entrega com retry e backoff exponencial; esgotadas as tentativas, vai para a DLQ. */
public class WebhookSender {
    private static final Logger log = LoggerFactory.getLogger(WebhookSender.class);

    /** Esperas entre as 5 tentativas. */
    public static final List<Duration> DEFAULT_BACKOFF = List.of(
            Duration.ofMillis(500), Duration.ofMillis(1000), Duration.ofMillis(2000), Duration.ofMillis(4000));

    @FunctionalInterface
    public interface DlqPublisher {
        void publish(DeadLetter deadLetter);
    }

    @FunctionalInterface
    public interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private final HttpClient http;
    private final DlqPublisher dlq;
    private final Sleeper sleeper;
    private final List<Duration> backoff;
    private final UrlGuard guard;
    private final Clock clock;

    public WebhookSender(HttpClient http, DlqPublisher dlq, Sleeper sleeper, List<Duration> backoff, UrlGuard guard,
                         Clock clock) {
        this.http = http;
        this.dlq = dlq;
        this.sleeper = sleeper;
        this.backoff = backoff;
        this.guard = guard;
        this.clock = clock;
    }

    public boolean deliver(Subscription sub, PublicEvent event) {
        byte[] body = toJson(event);
        HttpRequest.Builder base;
        try {
            URI uri = new URI(sub.url());
            var blocked = guard.blockedReason(uri);
            if (blocked.isPresent()) {
                return deadLetter(sub, event, blocked.get());
            }
            base = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .header("X-Event-Id", event.eventId().toString())
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        } catch (URISyntaxException | IllegalArgumentException e) {
            return deadLetter(sub, event, "URL inválida: " + e.getMessage());
        }
        String lastError = null;
        for (int attempt = 0; attempt <= backoff.size(); attempt++) {
            if (attempt > 0) {
                try {
                    sleeper.sleep(backoff.get(attempt - 1));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    lastError = "interrompido";
                    break;
                }
            }
            try {
                // timestamp novo a cada tentativa: o retry não chega ao receptor com assinatura "velha"
                long now = clock.instant().getEpochSecond();
                HttpRequest request = base.copy()
                        .header("X-Webhook-Timestamp", Long.toString(now))
                        .header("X-Signature", Signer.sign(sub.secret(), now, body))
                        .build();
                int status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
                if (status >= 200 && status < 300) {
                    return true;
                }
                lastError = "HTTP " + status;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                lastError = "interrompido";
                break;
            } catch (Exception e) {
                lastError = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
        }
        return deadLetter(sub, event, lastError);
    }

    private boolean deadLetter(Subscription sub, PublicEvent event, String reason) {
        log.warn("Webhook {} não entregue para evento {}: {}", sub.id(), event.eventId(), reason);
        dlq.publish(new DeadLetter(sub.id(), event, reason));
        return false;
    }

    private static byte[] toJson(PublicEvent event) {
        try {
            return LedgerJson.mapper().writeValueAsBytes(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
