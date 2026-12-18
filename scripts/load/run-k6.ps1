# Roda o k6 contra o stack (docker compose up) e salva os resultados em docs/results.
# Uso: .\scripts\load\run-k6.ps1
$ErrorActionPreference = 'Stop'
$root = Resolve-Path (Join-Path $PSScriptRoot '..\..')
$out = Join-Path $root 'docs\results'
New-Item -ItemType Directory -Force $out | Out-Null
$start = Get-Date

cmd /c "docker run --rm --network ledger_default -v `"$PSScriptRoot`":/scripts -v `"$out`":/out grafana/k6 run --summary-export=/out/k6-summary.json /scripts/k6-transfers.js 2>&1"
$k6Exit = $LASTEXITCODE

Start-Sleep 15  # deixa as sagas finais terminarem e o Prometheus raspar
$window = [int]((Get-Date) - $start).TotalSeconds
function Get-Prom($q) {
    $r = Invoke-RestMethod "http://localhost:9090/api/v1/query?query=$([uri]::EscapeDataString($q))"
    if ($r.data.result.Count -eq 0) { return 'n/a' }
    [math]::Round([double]$r.data.result[0].value[1], 4)
}
$saga = "sum(increase(ledger_saga_seconds_bucket[${window}s])) by (le)"
$result = [ordered]@{
    saga_p50_s = Get-Prom "histogram_quantile(0.50, $saga)"
    saga_p95_s = Get-Prom "histogram_quantile(0.95, $saga)"
    saga_p99_s = Get-Prom "histogram_quantile(0.99, $saga)"
    reconciliation_min_during_run = Get-Prom "min_over_time(min(ledger_reconciliation_ok)[${window}s:5s])"
    projector_max_lag = Get-Prom "max_over_time(sum(kafka_consumer_fetch_manager_records_lag{application='projector'})[${window}s:5s])"
    notifier_max_lag = Get-Prom "max_over_time(sum(kafka_consumer_fetch_manager_records_lag{application='notifier'})[${window}s:5s])"
}
$result | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $out 'k6-system-metrics.json')
Write-Host ($result | ConvertTo-Json)
exit $k6Exit
