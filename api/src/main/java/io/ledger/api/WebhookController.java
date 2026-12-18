package io.ledger.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.ledger.api.dto.WebhookRequest;
import io.ledger.common.LedgerJson;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;

@RestController
class WebhookController {
    private static final SecureRandom RANDOM = new SecureRandom();
    private final IdempotencyService idempotency;
    private final JdbcClient jdbc;

    WebhookController(IdempotencyService idempotency, JdbcClient jdbc) {
        this.idempotency = idempotency;
        this.jdbc = jdbc;
    }

    /** URL absoluta http(s) com host; o notifier ainda bloqueia destinos internos na entrega. */
    static void requireHttpUrl(String url) {
        try {
            var uri = new java.net.URI(url);
            boolean http = "http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme());
            if (!http || uri.getHost() == null || uri.getHost().isBlank()) {
                throw new ApiExceptions.InvalidRequest("url deve ser http(s) absoluta com host: " + url);
            }
        } catch (java.net.URISyntaxException e) {
            throw new ApiExceptions.InvalidRequest("url inválida: " + e.getMessage());
        }
    }

    @Operation(summary = "Registra um webhook; o secret retornado assina as entregas (HMAC-SHA256)")
    @PostMapping("/webhooks")
    ResponseEntity<String> register(@RequestHeader("Idempotency-Key") String key,
                                    @Valid @RequestBody WebhookRequest req) throws JsonProcessingException {
        requireHttpUrl(req.url());
        String hash = CommandController.sha256("POST /webhooks\n" + LedgerJson.mapper().writeValueAsString(req));
        StoredResponse r = idempotency.execute(key, hash, () -> {
            UUID id = CommandController.resourceId(key, "webhook");
            byte[] secret = new byte[32];
            RANDOM.nextBytes(secret);
            // Idempotente no reenvio: se a assinatura já existe, devolve o secret original.
            jdbc.sql("insert into api.webhook_subscriptions (id, url, secret, event_types) values (?, ?, ?, ?) on conflict do nothing")
                    .params(id, req.url(), HexFormat.of().formatHex(secret), req.eventTypes().toArray(String[]::new))
                    .update();
            String hex = jdbc.sql("select secret from api.webhook_subscriptions where id = ?").param(id)
                    .query(String.class).single();
            try {
                return new StoredResponse(201, LedgerJson.mapper().writeValueAsString(Map.of("id", id, "secret", hex)));
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        });
        return ResponseEntity.status(r.status()).contentType(MediaType.APPLICATION_JSON).body(r.body());
    }
}
