# Event-driven double-entry ledger

[![CI](https://github.com/Kaonashiz/ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/Kaonashiz/ledger/actions/workflows/ci.yml)

A double-entry ledger that moves money between accounts. The goal was to see how far you can push correctness
without database locks: concurrent requests, client retries and a processor crashing mid-transfer should never
lose or duplicate money. It uses Kafka Streams with exactly-once processing, a two-step transfer saga and a
CQRS read model in PostgreSQL.

Java 21 · Spring Boot 3.5 · Kafka 3.9 (KRaft) · Kafka Streams · PostgreSQL 16 · Flyway · Testcontainers · k6 · Prometheus · Grafana

| | |
|---|---|
| Throughput (single laptop) | 582 transfers/s, `POST` p95 200 ms |
| Transfer saga, request → final state | p50 0.41 s, p95 0.58 s |
| Chaos test: processor killed mid-load | 2,000 transfers, 0 lost, 0 duplicated, ledger reconciles |
| 1,000 concurrent transfers | total money unchanged, no negative balance |

Details and raw data: [docs/results](docs/results/README.md).

## Why I built this

I built this just for fun, in a language other than the one I usually work with. Java and the Kafka ecosystem
are the common choice for systems that move money, so it felt like the right tool for this problem.

---

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST + Idempotency-Key| API[api<br/>REST, idempotency]
    API -->|commands, key = account| CMD[(ledger.commands<br/>6 partitions)]
    CMD --> P[processor<br/>Kafka Streams, exactly-once<br/>single writer per account]
    P -->|saga follow-ups| CMD
    P -->|events| EVT[(ledger.events)]
    EVT --> PR[projector<br/>batch projection + reconciliation]
    EVT --> N[notifier<br/>signed webhooks, retry, DLQ]
    PR --> DB[(PostgreSQL<br/>read model)]
    API -->|GET| DB
    N -->|HTTP + HMAC| W[Webhook receivers]
```

How it stays consistent:

1. One writer per account. Commands are keyed by account id, so all commands for an account go to the same
   partition and are handled by one thread, in order. No locks and no lost updates.
2. Every event carries ledger entries that sum to zero. Money in flight sits in a `TRANSIT` system account, so the
   global sum is zero even halfway through a transfer.
3. The state change, the event and the next saga step are committed in one Kafka transaction (`exactly_once_v2`).
   After a crash the processor replays from the last commit and nothing is applied twice.
4. Command and event ids are derived from the client's `Idempotency-Key`. A retry after a partial failure produces
   the same command, and the processor drops it as a duplicate.

## The transfer saga

Source and destination usually live on different partitions, so a transfer is two local steps instead of a distributed lock:

```mermaid
sequenceDiagram
    participant API
    participant Src as Partition(source)
    participant Dst as Partition(destination)
    API->>Src: DebitForTransfer
    alt enough funds
        Src-->>Src: source −v, TRANSIT +v  (TransferDebited)
        Src->>Dst: CreditForTransfer
        alt destination exists
            Dst-->>Dst: TRANSIT −v, destination +v  (TransferCredited → COMPLETED)
        else unknown / cannot receive
            Dst->>Src: RefundTransfer  (TransferCreditRejected)
            Src-->>Src: TRANSIT −v, source +v  (TransferRefunded → FAILED)
        end
    else insufficient funds
        Src-->>Src: TransferDebitRejected → REJECTED
    end
```

`POST /transfers` answers `202 Accepted` with `status: PENDING`; `GET /transfers/{id}` returns
`PENDING | COMPLETED | REJECTED | FAILED`.

## Idempotency in three layers

| Layer | Mechanism |
|---|---|
| API | `Idempotency-Key` required on every `POST`. The key is reserved in Postgres, the command is published (waiting for the broker ack) outside any DB transaction, then the response is stored. Same key + same body → same response; different body → `422`. If Kafka fails the API answers `503` and marks the key as in doubt, since a timeout does not prove the command was not delivered. Only a retry with the same body is accepted after that, and it is deduplicated downstream. |
| Processor | Every command has a deterministic `commandId`; processed ids are kept in a state store (7-day retention). |
| Projector | Every event has a deterministic `eventId`; a unique table makes projection idempotent. |

## Design decisions and trade-offs

Why not a lock in the database? I compared three options:

| Approach | Trade-off |
|---|---|
| Pessimistic lock (`SELECT … FOR UPDATE`, fixed order) | Simple and provable; hot accounts queue up; throughput bound by one primary. |
| Optimistic lock (version + retry) | Fast with low contention, degrades under contention; retries complicate idempotency. |
| Event-sourced single writer on Kafka (chosen) | Scales by partition, no locks, crash-safe replay. Costs: eventual consistency on reads, more moving parts. |

Other decisions:

- System accounts have no state in the processor. Every transfer touches `TRANSIT`, and giving it a partition
  would turn it into a global bottleneck, so its balance only exists in the read model.
- The API publishes the command and then records the response, instead of using an outbox. This is safe because
  command ids are deterministic and the key stays "in doubt" after a failed publish. No DB connection is held while
  waiting for Kafka, so reads keep working during a Kafka outage.
- Webhook URLs must be absolute http(s) URLs. At delivery time the notifier refuses destinations that resolve to
  loopback, link-local (cloud metadata), private or multicast addresses, unless the host is listed in
  `LEDGER_WEBHOOKS_ALLOWED_HOSTS` (the compose demo allows `webhook-echo`).
- Amounts are integer cents everywhere. `100.99` or `"100"` in the JSON body is a `400`, never truncated.
- An event the projector or the notifier cannot deserialize goes to `ledger.events.dlq` with its original bytes
  and the `kafka_dlt-*` headers, and consumption continues. The processor skips unreadable commands
  (`LogAndContinue`) but stops on a processing error on purpose: for money I prefer a loud halt to a silently
  dropped command.
- `Idempotency-Key` must be 1 to 255 characters, otherwise `400`.
- Batch projection came out of the first load test: the projector fell 42k events behind, because it used one
  transaction per event and every transfer updated the same `TRANSIT` row. Projecting up to 500 events per
  transaction with per-account deltas brought the lag to 0 at full load. Details in
  [docs/results](docs/results/README.md#what-the-first-load-test-revealed).
- Reconciliation runs every 30 s and checks that the global sum is zero, every balance equals the sum of its
  entries, and no finished transfer left money in `TRANSIT`. It is exposed at `GET :8082/reconciliation` and as
  the `ledger_reconciliation_ok` metric.

## Running it

Requirements: Docker. (JDK 21 only to run the tests outside containers.)

```powershell
docker compose up -d --build
```

| Service | URL |
|---|---|
| API + Swagger UI | http://localhost:8080/swagger-ui.html |
| Reconciliation | http://localhost:8082/reconciliation?now=true |
| Grafana dashboard "Ledger" | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Webhook echo receiver (logs) | `docker compose logs -f webhook-echo` |

Quick tour (PowerShell):

```powershell
function Send-Post($path, $body) {
  Invoke-RestMethod -Method Post "http://localhost:8080$path" -ContentType application/json `
    -Headers @{ 'Idempotency-Key' = [guid]::NewGuid() } -Body ($body | ConvertTo-Json)
}
$a = (Send-Post '/accounts' @{}).id
$b = (Send-Post '/accounts' @{}).id
Send-Post "/accounts/$a/deposits" @{ amount = 2000 }           # cents
$t = (Send-Post '/transfers' @{ source = $a; destination = $b; amount = 1500 }).id
Start-Sleep 1                                                   # reads are eventually consistent
Invoke-RestMethod "http://localhost:8080/transfers/$t"          # COMPLETED
Invoke-RestMethod "http://localhost:8080/accounts/$a"           # balance 500
Send-Post '/webhooks' @{ url = 'http://webhook-echo:8080/hook'; eventTypes = @('transfer.completed') }
```

### Verifying a webhook

Each delivery carries `X-Event-Id`, `X-Webhook-Timestamp` (Unix seconds) and
`X-Signature: sha256=<hex>`, where the hex is `HMAC-SHA256(secret, "<timestamp>.<raw body>")` using the
`secret` returned when the webhook was registered. A receiver should recompute the signature, compare it in
constant time, reject timestamps older than ~5 minutes (replay protection) and de-duplicate on `X-Event-Id`
(delivery is at-least-once).

## Tests

| Command | What it proves |
|---|---|
| `.\mvnw.cmd verify` | Unit tests of the account rules and the Kafka Streams topology (`TopologyTestDriver`); integration tests with real Postgres and Kafka (Testcontainers): idempotency under 10 concurrent requests, Kafka outage → `503`, out-of-order projection never regresses a status, reconciliation catches tampering. |
| `.\mvnw.cmd -Pe2e -pl e2e -am verify` (stack running) | 1,000 concurrent transfers keep the total; 50 retries debit once; refund and rejection paths. |
| `.\scripts\chaos.ps1` (stack running) | Kills the processor mid-load; everything reconciles. |
| `.\scripts\load\run-k6.ps1` (stack running) | k6 load test; writes results to `docs/results`. |

## Project layout

```
common/     commands, events, ids, JSON serde (shared contracts)
processor/  Kafka Streams topology + pure AccountDecider (business rules)
projector/  read model projection, reconciliation, saga latency metric
api/        REST commands (idempotent) and queries, OpenAPI
notifier/   webhook delivery: HMAC-SHA256, exponential backoff, DLQ
e2e/        end-to-end tests against the running stack
infra/      Kafka topics, Prometheus, Grafana provisioning
docs/       load test results
```

## Known limitations

- Reads are eventually consistent (typically < 1 s behind).
- Webhook retries are synchronous and block their partition; under sustained 580 transfers/s the notifier falls
  behind and catches up after the load (delivery is at-least-once, consumers dedupe by `eventId`).
- Single Kafka broker and single Postgres: the topology is ready for replication, the compose file is not.
- The SSRF guard resolves DNS before sending; a DNS-rebinding race between check and connect is not covered.
- Processor deduplication keeps command ids for 7 days: retry a failed request within that window.
- `docker compose down -v` wipes Kafka, Postgres and Streams state together (they must stay in sync);
  plain `down`/`up` keeps all three.
- No authentication, no multi-currency, no withdrawals: out of scope by design.

## License

[MIT](LICENSE)
