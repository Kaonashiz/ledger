package io.ledger.api;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

class QueryControllerIT extends ApiTestBase {

    @BeforeEach
    void cleanReadModel() {
        jdbc.sql("truncate readmodel.entries, readmodel.transfers").update();
        jdbc.sql("delete from readmodel.accounts where id not in ('EXTERNAL','TRANSIT')").update();
        jdbc.sql("insert into readmodel.accounts (id, status, balance) values ('A', 'OPEN', 1500)").update();
    }

    @Test
    void accountFound() {
        var res = http.getForEntity("/accounts/A", Map.class);
        assertThat(res.getStatusCode().value()).isEqualTo(200);
        assertThat(res.getBody()).containsEntry("id", "A").containsEntry("status", "OPEN");
        assertThat(((Number) res.getBody().get("balance")).longValue()).isEqualTo(1500);
    }

    @Test
    void accountNotFound404() {
        assertThat(http.getForEntity("/accounts/nope", Map.class).getStatusCode().value()).isEqualTo(404);
    }

    @Test
    @SuppressWarnings("unchecked")
    void statementPaginates() {
        for (int i = 1; i <= 120; i++) {
            jdbc.sql("insert into readmodel.entries (event_id, account_id, amount, created_at) values (?, 'A', ?, now())")
                    .params(UUID.randomUUID(), i).update();
        }
        List<Long> seen = new ArrayList<>();
        List<Integer> pageSizes = new ArrayList<>();
        String cursor = null;
        do {
            var url = "/accounts/A/statement?limit=50" + (cursor == null ? "" : "&cursor=" + cursor);
            Map<String, Object> page = http.getForObject(url, Map.class);
            var items = (List<Map<String, Object>>) page.get("items");
            pageSizes.add(items.size());
            items.forEach(it -> seen.add(((Number) it.get("amount")).longValue()));
            cursor = (String) page.get("nextCursor");
        } while (cursor != null);
        assertThat(pageSizes).containsExactly(50, 50, 20);
        assertThat(seen).hasSize(120).doesNotHaveDuplicates();
        assertThat(seen.getFirst()).isEqualTo(120);
    }

    @Test
    void statementLimitCapped() {
        assertThat(http.getForEntity("/accounts/A/statement?limit=500", Map.class).getStatusCode().value())
                .isEqualTo(400);
    }

    @Test
    void transferPendingBeforeProjection() {
        UUID id = UUID.randomUUID();
        jdbc.sql("insert into api.transfer_requests (id, source, destination, amount) values (?, 'A', 'B', 100)")
                .param(id).update();
        var res = http.getForEntity("/transfers/" + id, Map.class);
        assertThat(res.getStatusCode().value()).isEqualTo(200);
        assertThat(res.getBody()).containsEntry("status", "PENDING");
    }

    @Test
    void transferProjectedWins() {
        UUID id = UUID.randomUUID();
        jdbc.sql("insert into api.transfer_requests (id, source, destination, amount) values (?, 'A', 'B', 100)")
                .param(id).update();
        jdbc.sql("""
                insert into readmodel.transfers (id, source, destination, amount, status, created_at)
                values (?, 'A', 'B', 100, 'COMPLETED', now())""").param(id).update();
        assertThat(http.getForObject("/transfers/" + id, Map.class)).containsEntry("status", "COMPLETED");
    }

    @Test
    void transferNotFound404() {
        assertThat(http.getForEntity("/transfers/" + UUID.randomUUID(), Map.class).getStatusCode().value())
                .isEqualTo(404);
    }

    @Test
    void webhookRegistered() {
        var res = post("/webhooks", "k-wh", Map.of("url", "http://example.test/hook",
                "eventTypes", List.of("transfer.completed")));
        assertThat(res.getStatusCode().value()).isEqualTo(201);
        assertThat((String) res.getBody().get("secret")).matches("[0-9a-f]{64}");
        assertThat(jdbc.sql("select count(*) from api.webhook_subscriptions").query(Long.class).single())
                .isEqualTo(1);
    }

    @Test
    void webhookInvalidUrl400() {
        var res = post("/webhooks", "k-wh2", Map.of("url", "not a url", "eventTypes", List.of("transfer.completed")));
        assertThat(res.getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void swaggerAvailable() {
        assertThat(http.getForEntity("/v3/api-docs", String.class).getBody()).contains("/transfers");
    }

    @Test
    void webhookMalformedUrls400() {
        for (String url : List.of("http:///x", "http://%zz", "ftp://example.test/hook", "http://")) {
            var res = post("/webhooks", "k-bad-" + url.hashCode(), Map.of("url", url,
                    "eventTypes", List.of("transfer.completed")));
            assertThat(res.getStatusCode().value()).as(url).isEqualTo(400);
        }
    }
}
