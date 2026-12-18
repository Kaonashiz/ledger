package io.ledger.e2e;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;

class ConcurrencyE2ETest {
    private final LedgerClient client = new LedgerClient();

    @Test
    void thousandParallelTransfers() throws Exception {
        List<String> accounts = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String id = client.openAccount();
            client.deposit(id, 100_000);
            accounts.add(id);
        }

        // 64 requisições em voo ao mesmo tempo: o port-forward do Docker no Windows recusa rajadas de 1000 conexões.
        var inFlight = new Semaphore(64);
        List<Future<UUID>> futures = new ArrayList<>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 1000; i++) {
                futures.add(pool.submit(() -> {
                    var rnd = ThreadLocalRandom.current();
                    int from = rnd.nextInt(10);
                    int to = (from + 1 + rnd.nextInt(9)) % 10;
                    inFlight.acquire();
                    try {
                        return client.transfer(accounts.get(from), accounts.get(to), 1 + rnd.nextInt(5000));
                    } finally {
                        inFlight.release();
                    }
                }));
            }
        }
        List<UUID> ids = new ArrayList<>();
        for (Future<UUID> f : futures) {
            ids.add(f.get());
        }

        for (UUID id : ids) {
            assertThat(client.awaitTerminal(id, Duration.ofSeconds(60)).status()).isIn("COMPLETED", "REJECTED");
        }

        long total = 0;
        for (String a : accounts) {
            long b = client.balance(a);
            assertThat(b).as("saldo de %s", a).isNotNegative();
            total += b;
        }
        assertThat(total).isEqualTo(1_000_000);
        LedgerClient.await(() -> client.balance("TRANSIT") == 0, Duration.ofSeconds(30), "TRANSIT não zerou");
        assertThat(client.reconcile().problems()).isEmpty();
    }
}
