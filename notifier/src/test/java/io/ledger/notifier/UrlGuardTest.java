package io.ledger.notifier;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class UrlGuardTest {
    private final UrlGuard guard = new UrlGuard(Set.of("webhook-echo"));

    private String reason(String url) {
        return guard.blockedReason(URI.create(url)).orElse(null);
    }

    @Test
    void blocksInternalDestinations() {
        assertThat(reason("http://localhost:8080/x")).isNotNull();
        assertThat(reason("http://127.0.0.1/x")).isNotNull();
        assertThat(reason("http://169.254.169.254/latest/meta-data")).isNotNull();
        assertThat(reason("http://10.0.0.5/x")).isNotNull();
        assertThat(reason("http://192.168.1.10/x")).isNotNull();
        assertThat(reason("http://172.18.0.4/x")).isNotNull();
        assertThat(reason("http://[::1]/x")).isNotNull();
        assertThat(reason("http://0.0.0.0/x")).isNotNull();
    }

    @Test
    void allowsPublicAddresses() {
        assertThat(reason("https://93.184.216.34/hook")).isNull();
    }

    @Test
    void allowlistedHostSkipsCheck() {
        assertThat(reason("http://webhook-echo:8080/hook")).isNull();
    }

    @Test
    void unresolvableHostIsBlocked() {
        assertThat(reason("http://does-not-exist.invalid/hook")).isNotNull();
    }
}
