package io.ledger.api;

/** Resposta HTTP guardada junto da chave de idempotência; body é JSON. */
public record StoredResponse(int status, String body) {
}
