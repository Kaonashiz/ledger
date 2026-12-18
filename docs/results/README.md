# Measured results

Environment: Windows 10 laptop with Docker Desktop (WSL2), every service on one host, a single Kafka broker
with 6 partitions, Postgres 16. Measured on 2026-12-18.

## Load (k6): `scripts/load/run-k6.ps1`

50 virtual users sending `POST /transfers` back to back for 2 minutes, across 20 accounts.

| Metric | Value |
|---|---|
| Throughput | **582 transfers/s** (73,568 in 2 min) |
| `POST /transfers` median / p95 | 68 ms / **200 ms** |
| `202` responses | 100% |
| Saga (POST → final state) p50 / p95 / p99 | 0.41 s / **0.58 s** / 0.63 s |
| Max projector lag during load | 0 events |
| Reconciliation during load | OK throughout |
| Max notifier (webhook) lag | 24,169 events (caught up after the run) |

Raw files: [`k6-summary.json`](k6-summary.json), [`k6-system-metrics.json`](k6-system-metrics.json).

## Concurrency (e2e): `.\mvnw.cmd -Pe2e -pl e2e -am verify`

1,000 random transfers across 10 accounts (100,000 cents each), 64 in flight at a time: all finish, the accounts
still add up to 1,000,000, none goes negative, `TRANSIT` returns to 0 and reconciliation finds nothing. Also
passing: 50 retries with the same `Idempotency-Key` debit once; a transfer to a missing account ends `FAILED`
and is refunded; insufficient funds ends `REJECTED`.

## Chaos: `.\scripts\chaos.ps1`

2,000 transfers; the processor container is killed with `docker compose kill` while they are being sent and
started again 10 s later.

```
Transferencias: 2000 (COMPLETED=1172, REJECTED=828)
Pendentes: 0 | Soma das contas: 1000000 (esperado 1000000) | Negativas: 0 | Reconciliacao ok: True
OK
```

Rejections are expected: the random volume (~5 million) exceeds the money in the system (1 million).

## What the first load test revealed

The first run projected **one event per database transaction**, and every transfer event updated the same
`TRANSIT` account row. At 780 transfers/s the projector fell **42,000 events behind**, saga latency went past
30 s and reconciliation raised false alarms (a credit projected before its debit for longer than the 30 s grace
period). The money in the processor was right all along; only the read side was late.

Fix: **batch projection** — up to 500 events per transaction, balance deltas summed per account, rows always
locked in the same order. Afterwards: lag 0 and saga p95 under 0.6 s at full load.
