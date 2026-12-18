# Resultados medidos

Ambiente: notebook Windows 10 com Docker Desktop (WSL2), todos os serviços em um único host,
Kafka com 1 broker e 6 partições, Postgres 16. Medido em 2026-12-18.

## Carga (k6): `scripts/load/run-k6.ps1`

50 usuários virtuais fazendo `POST /transfers` sem pausa por 2 minutos, entre 20 contas.

| Métrica | Valor |
|---|---|
| Throughput | **582 transferências/s** (73.568 em 2 min) |
| `POST /transfers`: mediana / p95 | 68 ms / **200 ms** |
| Respostas 202 | 100% |
| Saga (POST → estado final): p50 / p95 / p99 | 0,41 s / **0,58 s** / 0,63 s |
| Atraso máximo do projector durante a carga | 0 eventos |
| Reconciliação durante a carga | ok o tempo todo |
| Atraso máximo do notifier (webhooks) | 24.169 eventos (recupera após a carga) |

Arquivos brutos: [`k6-summary.json`](k6-summary.json), [`k6-system-metrics.json`](k6-system-metrics.json).

## Concorrência (e2e): `.\mvnw.cmd -Pe2e -pl e2e -am verify`

1000 transferências aleatórias entre 10 contas (100.000 centavos cada), 64 em voo ao mesmo tempo:
todas terminam, a soma das contas continua 1.000.000, nenhuma fica negativa, `TRANSIT` volta a 0 e a
reconciliação não acha divergência. Também passam: 50 reenvios com a mesma `Idempotency-Key` debitam uma
única vez; transferência para conta inexistente termina `FAILED` com estorno; saldo insuficiente termina `REJECTED`.

## Caos: `.\scripts\chaos.ps1`

2000 transferências; o contêiner do processor é morto com `docker compose kill` no meio do envio e
religado 10 s depois.

```
Transferencias: 2000 (COMPLETED=1172, REJECTED=828)
Pendentes: 0 | Soma das contas: 1000000 (esperado 1000000) | Negativas: 0 | Reconciliacao ok: True
OK
```

As rejeições são esperadas: o volume sorteado (~5 milhões) é maior que o dinheiro existente (1 milhão).

## O que a primeira rodada de carga revelou

Na primeira medição o projector gravava **um evento por transação**, e todo evento de transferência
atualizava a mesma linha da conta `TRANSIT`. A 780 transferências/s ele acumulou **42 mil eventos de
atraso**, a latência da saga passou de 30 s e a reconciliação acusou falsos positivos (crédito projetado
antes do débito por mais tempo que a tolerância de 30 s). O dinheiro no processor estava correto; só a
leitura estava atrasada.

Correção: projeção **em lote** (até 500 eventos por transação, variações de saldo somadas por conta,
linhas travadas sempre na mesma ordem). Depois disso: atraso 0 e saga com p95 abaixo de 0,6 s.
