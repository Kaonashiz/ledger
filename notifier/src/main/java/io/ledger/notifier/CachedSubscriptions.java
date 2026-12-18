package io.ledger.notifier;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/** Cache curto das assinaturas por tipo de evento: evita uma consulta ao banco por evento sob carga. */
class CachedSubscriptions {
    private record Entry(List<Subscription> subscriptions, Instant loadedAt) {
    }

    private final Function<String, List<Subscription>> loader;
    private final Clock clock;
    private final Duration ttl;
    private final Map<String, Entry> byType = new ConcurrentHashMap<>();

    CachedSubscriptions(Function<String, List<Subscription>> loader, Clock clock, Duration ttl) {
        this.loader = loader;
        this.clock = clock;
        this.ttl = ttl;
    }

    List<Subscription> findByEventType(String type) {
        Instant now = clock.instant();
        return byType.compute(type, (t, cached) ->
                cached != null && cached.loadedAt().plus(ttl).isAfter(now)
                        ? cached
                        : new Entry(loader.apply(t), now)).subscriptions();
    }
}
