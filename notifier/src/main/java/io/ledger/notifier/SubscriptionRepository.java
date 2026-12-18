package io.ledger.notifier;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** Lê as assinaturas gravadas pela api (schema api). */
@Repository
class SubscriptionRepository {
    private final JdbcClient jdbc;

    SubscriptionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    List<Subscription> findByEventType(String type) {
        return jdbc.sql("select id, url, secret, event_types from api.webhook_subscriptions where ? = any(event_types)")
                .param(type)
                .query((rs, i) -> new Subscription(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3),
                        Arrays.asList((String[]) rs.getArray(4).getArray())))
                .list();
    }
}
