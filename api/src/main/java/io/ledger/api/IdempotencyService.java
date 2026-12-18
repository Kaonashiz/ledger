package io.ledger.api;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.util.function.Supplier;

/**
 * Executa uma ação no máximo uma vez por Idempotency-Key, sem segurar conexão do banco enquanto espera o Kafka.
 *
 * <ol>
 *   <li>Reserva a chave (status nulo = "em andamento ou em dúvida"), num comando curto.</li>
 *   <li>Roda a ação fora de transação. Se ela falhar (ex.: Kafka fora → 503), a chave continua reservada:
 *       um 503 não prova que o comando não foi entregue (o ack pode ter se perdido).</li>
 *   <li>Grava a resposta.</li>
 * </ol>
 * Reenvio com a mesma chave e o mesmo corpo repete a ação — ela é idempotente (ids determinísticos, o processor
 * deduplica). Corpo diferente → 422, mesmo se a primeira tentativa ficou em dúvida.
 */
@Service
public class IdempotencyService {
    private record Existing(String requestHash, StoredResponse response) {
    }

    private final JdbcClient jdbc;

    public IdempotencyService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public StoredResponse execute(String key, String requestHash, Supplier<StoredResponse> action) {
        requireValidKey(key);
        int inserted = jdbc.sql("insert into api.idempotency_keys (key, request_hash) values (?, ?) on conflict do nothing")
                .params(key, requestHash).update();
        if (inserted == 0) {
            Existing existing = jdbc.sql("select request_hash, status, body::text from api.idempotency_keys where key = ?")
                    .param(key)
                    .query((rs, i) -> new Existing(rs.getString(1),
                            rs.getObject(2) == null ? null : new StoredResponse(rs.getInt(2), rs.getString(3))))
                    .single();
            if (!requestHash.equals(existing.requestHash())) {
                throw new ApiExceptions.IdempotencyConflict(key);
            }
            if (existing.response() != null) {
                return existing.response();
            }
        }
        StoredResponse response = action.get();
        jdbc.sql("update api.idempotency_keys set status = ?, body = ?::jsonb where key = ?")
                .params(response.status(), response.body(), key).update();
        return response;
    }

    /** Mesmo limite que provedores de pagamento usam; evita chave gigante estourando o índice do Postgres (500). */
    static final int MAX_KEY_LENGTH = 255;

    static void requireValidKey(String key) {
        if (key == null || key.isBlank()) {
            throw new ApiExceptions.InvalidRequest("Idempotency-Key não pode ser vazia");
        }
        if (key.length() > MAX_KEY_LENGTH) {
            throw new ApiExceptions.InvalidRequest("Idempotency-Key deve ter no máximo " + MAX_KEY_LENGTH + " caracteres");
        }
    }
}
