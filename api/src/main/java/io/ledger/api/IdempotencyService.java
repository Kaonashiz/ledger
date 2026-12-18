package io.ledger.api;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.function.Supplier;

/**
 * Executa uma ação no máximo uma vez por Idempotency-Key.
 * A chave é inserida na mesma transação da ação: se a ação falha (ex.: Kafka fora), tudo volta e a chave fica livre.
 * Requisições simultâneas com a mesma chave esperam o lock da linha e recebem a resposta guardada.
 */
@Service
public class IdempotencyService {
    private final JdbcClient jdbc;

    public IdempotencyService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public StoredResponse execute(String key, String requestHash, Supplier<StoredResponse> action) {
        int inserted = jdbc.sql("insert into api.idempotency_keys (key, request_hash) values (?, ?) on conflict do nothing")
                .params(key, requestHash).update();
        if (inserted == 0) {
            var existing = jdbc.sql("select request_hash, status, body::text from api.idempotency_keys where key = ?")
                    .param(key)
                    .query((rs, i) -> new Object[]{rs.getString(1), new StoredResponse(rs.getInt(2), rs.getString(3))})
                    .single();
            if (!requestHash.equals(existing[0])) {
                throw new ApiExceptions.IdempotencyConflict(key);
            }
            return (StoredResponse) existing[1];
        }
        StoredResponse response = action.get();
        jdbc.sql("update api.idempotency_keys set status = ?, body = ?::jsonb where key = ?")
                .params(response.status(), response.body(), key).update();
        return response;
    }
}
