package io.ledger.e2e;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class IdempotencyE2ETest {
    private final LedgerClient client = new LedgerClient();

    @Test
    void retryStormDoesNotDuplicate() {
        String a = client.openAccount();
        String b = client.openAccount();
        client.deposit(a, 10_000);
        String key = "storm-" + UUID.randomUUID();

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 50; i++) {
                pool.submit(() -> client.transfer(a, b, 1000, key));
            }
        }
        UUID id = client.transfer(a, b, 1000, key);
        assertThat(client.awaitTerminal(id, Duration.ofSeconds(30)).status()).isEqualTo("COMPLETED");

        assertThat(client.balance(a)).isEqualTo(9_000);
        assertThat(client.balance(b)).isEqualTo(1_000);
    }

    @Test
    void transferToUnknownRefunded() {
        String a = client.openAccount();
        client.deposit(a, 5_000);

        UUID id = client.transfer(a, "nao-existe", 3_000);
        var result = client.awaitTerminal(id, Duration.ofSeconds(30));

        assertThat(result.status()).isEqualTo("FAILED");
        assertThat(result.reason()).isEqualTo("ACCOUNT_NOT_FOUND");
        LedgerClient.await(() -> client.balance(a) == 5_000, Duration.ofSeconds(10), "estorno não voltou");
    }

    @Test
    void insufficientFundsRejected() {
        String a = client.openAccount();
        String b = client.openAccount();
        client.deposit(a, 100);

        var result = client.awaitTerminal(client.transfer(a, b, 101), Duration.ofSeconds(30));

        assertThat(result.status()).isEqualTo("REJECTED");
        assertThat(client.balance(a)).isEqualTo(100);
    }
}
