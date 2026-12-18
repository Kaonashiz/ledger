package io.ledger.api;

final class ApiExceptions {
    private ApiExceptions() {
    }

    static class InvalidRequest extends RuntimeException {
        InvalidRequest(String message) {
            super(message);
        }
    }

    static class IdempotencyConflict extends RuntimeException {
        IdempotencyConflict(String key) {
            super("Idempotency-Key '" + key + "' já foi usada com outro corpo de requisição");
        }
    }

    static class PublishFailed extends RuntimeException {
        PublishFailed(Throwable cause) {
            super("Não foi possível publicar o comando no Kafka; tente de novo com a mesma Idempotency-Key", cause);
        }
    }
}
