package io.ledger.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;

/** Cliente HTTP mínimo da API, para os testes ponta a ponta contra o docker compose. */
final class LedgerClient {
    record TransferView(UUID id, String source, String destination, long amount, String status, String reason) {
    }

    record ReconciliationReport(boolean ok, List<String> problems) {
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    private final String api = System.getProperty("ledger.api", "http://localhost:8080");
    private final String projector = System.getProperty("ledger.projector", "http://localhost:8082");
    private final HttpClient http = HttpClient.newBuilder()
            .executor(Executors.newVirtualThreadPerTaskExecutor())
            .connectTimeout(Duration.ofSeconds(5)).build();

    String openAccount() {
        String id = post("/accounts", UUID.randomUUID().toString(), "{}").get("id").asText();
        await(() -> balanceOrNull(id) != null, Duration.ofSeconds(30), "conta " + id + " não apareceu");
        return id;
    }

    void deposit(String accountId, long amount) {
        long before = balance(accountId);
        post("/accounts/" + accountId + "/deposits", UUID.randomUUID().toString(), "{\"amount\":" + amount + "}");
        await(() -> balance(accountId) == before + amount, Duration.ofSeconds(30), "depósito não projetado");
    }

    UUID transfer(String source, String destination, long amount) {
        return transfer(source, destination, amount, UUID.randomUUID().toString());
    }

    UUID transfer(String source, String destination, long amount, String key) {
        String body = "{\"source\":\"%s\",\"destination\":\"%s\",\"amount\":%d}".formatted(source, destination, amount);
        return UUID.fromString(post("/transfers", key, body).get("id").asText());
    }

    TransferView awaitTerminal(UUID transferId, Duration timeout) {
        TransferView[] last = new TransferView[1];
        await(() -> {
            last[0] = read(get(api + "/transfers/" + transferId), TransferView.class);
            return !"PENDING".equals(last[0].status());
        }, timeout, "transferência " + transferId + " não terminou");
        return last[0];
    }

    long balance(String accountId) {
        Long b = balanceOrNull(accountId);
        if (b == null) {
            throw new IllegalStateException("conta inexistente: " + accountId);
        }
        return b;
    }

    ReconciliationReport reconcile() {
        return read(get(projector + "/reconciliation?now=true"), ReconciliationReport.class);
    }

    private Long balanceOrNull(String accountId) {
        HttpResponse<String> r = send(HttpRequest.newBuilder(URI.create(api + "/accounts/" + accountId)).GET().build());
        return r.statusCode() == 404 ? null : tree(r.body()).get("balance").asLong();
    }

    private JsonNode post(String path, String key, String body) {
        var req = HttpRequest.newBuilder(URI.create(api + path))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", key)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        HttpResponse<String> r = send(req);
        if (r.statusCode() / 100 != 2) {
            throw new IllegalStateException("POST " + path + " → " + r.statusCode() + ": " + r.body());
        }
        return tree(r.body());
    }

    private String get(String url) {
        HttpResponse<String> r = send(HttpRequest.newBuilder(URI.create(url)).GET().build());
        if (r.statusCode() != 200) {
            throw new IllegalStateException("GET " + url + " → " + r.statusCode());
        }
        return r.body();
    }

    private HttpResponse<String> send(HttpRequest req) {
        try {
            return http.send(req, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static JsonNode tree(String body) {
        try {
            return JSON.readTree(body);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static <T> T read(String body, Class<T> type) {
        try {
            return JSON.configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                    false).readValue(body, type);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    interface Condition {
        boolean met();
    }

    static void await(Condition condition, Duration timeout, String message) {
        Instant deadline = Instant.now().plus(timeout);
        List<String> errors = new ArrayList<>();
        while (Instant.now().isBefore(deadline)) {
            try {
                if (condition.met()) {
                    return;
                }
            } catch (RuntimeException e) {
                errors.add(e.getMessage());
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new AssertionError(message + (errors.isEmpty() ? "" : " (último erro: " + errors.getLast() + ")"));
    }
}
