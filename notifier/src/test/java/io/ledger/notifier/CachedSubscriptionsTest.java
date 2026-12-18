package io.ledger.notifier;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class CachedSubscriptionsTest {
    private Instant now = Instant.parse("2026-12-18T12:00:00Z");
    private final Clock clock = new Clock() {
        public ZoneOffset getZone() { return ZoneOffset.UTC; }
        public Clock withZone(java.time.ZoneId z) { return this; }
        public Instant instant() { return now; }
    };
    private final AtomicInteger loads = new AtomicInteger();
    private final Subscription sub = new Subscription(UUID.randomUUID(), "http://x", "s", List.of("transfer.completed"));
    private final CachedSubscriptions cache = new CachedSubscriptions(type -> {
        loads.incrementAndGet();
        return List.of(sub);
    }, clock, Duration.ofSeconds(5));

    @Test
    void reusesWithinTtl() {
        assertThat(cache.findByEventType("transfer.completed")).containsExactly(sub);
        now = now.plusSeconds(4);
        assertThat(cache.findByEventType("transfer.completed")).containsExactly(sub);
        assertThat(loads).hasValue(1);
    }

    @Test
    void reloadsAfterTtl() {
        cache.findByEventType("transfer.completed");
        now = now.plusSeconds(6);
        cache.findByEventType("transfer.completed");
        assertThat(loads).hasValue(2);
    }

    @Test
    void cachesPerType() {
        cache.findByEventType("transfer.completed");
        cache.findByEventType("transfer.failed");
        assertThat(loads).hasValue(2);
    }
}
