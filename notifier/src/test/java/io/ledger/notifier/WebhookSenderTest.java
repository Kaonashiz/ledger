package io.ledger.notifier;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

class WebhookSenderTest {
    @RegisterExtension
    static WireMockExtension wm = WireMockExtension.newInstance().options(wireMockConfig().dynamicPort()).build();

    private final List<DeadLetter> dlq = new ArrayList<>();
    private final List<Duration> sleeps = new ArrayList<>();
    private final WebhookSender sender = new WebhookSender(HttpClient.newHttpClient(), dlq::add, sleeps::add,
            WebhookSender.DEFAULT_BACKOFF, new UrlGuard(Set.of("localhost")),
            java.time.Clock.fixed(java.time.Instant.ofEpochSecond(1766000000L), java.time.ZoneOffset.UTC));
    private final PublicEvent event = new PublicEvent(UUID.randomUUID(), "transfer.completed",
            Instant.parse("2026-12-18T12:00:00Z"), Map.of("amount", 1500));

    private Subscription subscription() {
        return new Subscription(UUID.randomUUID(), wm.baseUrl() + "/hook", "s3cr3t", List.of("transfer.completed"));
    }

    @Test
    void retriesThenSucceeds() {
        wm.stubFor(post("/hook").inScenario("flaky").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(serverError()).willSetStateTo("second"));
        wm.stubFor(post("/hook").inScenario("flaky").whenScenarioStateIs("second")
                .willReturn(serverError()).willSetStateTo("third"));
        wm.stubFor(post("/hook").inScenario("flaky").whenScenarioStateIs("third").willReturn(ok()));

        assertThat(sender.deliver(subscription(), event)).isTrue();

        List<LoggedRequest> requests = wm.findAll(postRequestedFor(urlEqualTo("/hook")));
        assertThat(requests).hasSize(3);
        LoggedRequest last = requests.getLast();
        assertThat(last.getHeader("X-Webhook-Timestamp")).isEqualTo("1766000000");
        assertThat(last.getHeader("X-Signature")).isEqualTo(Signer.sign("s3cr3t", 1766000000L, last.getBody()));
        assertThat(last.getHeader("X-Event-Id")).isEqualTo(event.eventId().toString());
        assertThat(sleeps).containsExactly(Duration.ofMillis(500), Duration.ofMillis(1000));
        assertThat(dlq).isEmpty();
    }

    @Test
    void exhaustsToDlq() {
        wm.stubFor(post("/hook").willReturn(serverError()));

        var sub = subscription();
        assertThat(sender.deliver(sub, event)).isFalse();

        assertThat(wm.findAll(postRequestedFor(urlEqualTo("/hook")))).hasSize(5);
        assertThat(sleeps).containsExactly(Duration.ofMillis(500), Duration.ofMillis(1000),
                Duration.ofMillis(2000), Duration.ofMillis(4000));
        assertThat(dlq).singleElement().satisfies(d -> {
            assertThat(d.subscriptionId()).isEqualTo(sub.id());
            assertThat(d.event()).isEqualTo(event);
            assertThat(d.lastError()).contains("500");
        });
    }

    @Test
    void unreachableEndpointGoesToDlq() {
        var sub = new Subscription(UUID.randomUUID(), "http://localhost:1/hook", "s", List.of("transfer.completed"));
        assertThat(sender.deliver(sub, event)).isFalse();
        assertThat(dlq).hasSize(1);
    }

    @Test
    void malformedUrlGoesToDlq() {
        var sub = new Subscription(UUID.randomUUID(), "http:///x", "s", List.of("transfer.completed"));
        assertThat(sender.deliver(sub, event)).isFalse();
        assertThat(dlq).hasSize(1);
        assertThat(sleeps).isEmpty();
    }

    @Test
    void blockedDestinationGoesToDlqWithoutRetry() {
        var sub = new Subscription(UUID.randomUUID(), "http://169.254.169.254/latest", "s", List.of("transfer.completed"));
        assertThat(sender.deliver(sub, event)).isFalse();
        assertThat(dlq).singleElement().satisfies(d -> assertThat(d.lastError()).contains("bloqueado"));
        assertThat(sleeps).isEmpty();
    }
}
