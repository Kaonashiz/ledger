# Teste de caos: gera transferencias, mata o processor no meio, sobe de novo
# e confere que nenhum centavo foi perdido ou duplicado.
# Uso (com o stack no ar): .\scripts\chaos.ps1
param(
    [int]$Transfers = 2000,
    [string]$Api = 'http://localhost:8080',
    [string]$Projector = 'http://localhost:8082'
)
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '..\docker-compose.yml'

function Send-Command($path, $body) {
    Invoke-RestMethod -Method Post -Uri "$Api$path" -ContentType 'application/json' `
        -Headers @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() } -Body ($body | ConvertTo-Json)
}
function Get-Balance($id) {
    try { (Invoke-RestMethod "$Api/accounts/$id").balance } catch { $null }
}
function Wait-Until([scriptblock]$cond, [int]$seconds, [string]$what) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) { if (& $cond) { return }; Start-Sleep -Milliseconds 300 }
    throw "Timeout esperando: $what"
}

Write-Host "Criando 10 contas com 100000 centavos cada..."
$accounts = @()
for ($i = 0; $i -lt 10; $i++) {
    $id = (Send-Command '/accounts' @{}).id
    Wait-Until { $null -ne (Get-Balance $id) } 30 "conta $id"
    Send-Command "/accounts/$id/deposits" @{ amount = 100000 } | Out-Null
    Wait-Until { (Get-Balance $id) -eq 100000 } 30 "deposito em $id"
    $accounts += $id
}

Write-Host "Agendando: kill do processor em 5 s, start 10 s depois."
$chaos = Start-Job -ArgumentList $compose -ScriptBlock {
    param($compose)
    Start-Sleep 5
    cmd /c "docker compose -f `"$compose`" kill processor >nul 2>&1"
    $killedAt = Get-Date
    Start-Sleep 10
    cmd /c "docker compose -f `"$compose`" start processor >nul 2>&1"
    "processor morto as $($killedAt.ToString('HH:mm:ss')) e religado as $((Get-Date).ToString('HH:mm:ss'))"
}

Write-Host "Disparando $Transfers transferencias..."
$rnd = New-Object System.Random
$ids = New-Object System.Collections.Generic.List[string]
for ($i = 0; $i -lt $Transfers; $i++) {
    $from = $rnd.Next(10); $to = ($from + 1 + $rnd.Next(9)) % 10
    $ids.Add((Send-Command '/transfers' @{ source = $accounts[$from]; destination = $accounts[$to]; amount = 1 + $rnd.Next(5000) }).id)
}
Receive-Job -Wait $chaos | Write-Host
Remove-Job $chaos

Write-Host "Esperando todas as transferencias terminarem..."
$pending = $ids
$deadline = (Get-Date).AddSeconds(300)
while ($pending.Count -gt 0 -and (Get-Date) -lt $deadline) {
    $pending = @($pending | Where-Object { (Invoke-RestMethod "$Api/transfers/$_").status -eq 'PENDING' })
    if ($pending.Count -gt 0) { Start-Sleep 2 }
}
$statuses = $ids | ForEach-Object { (Invoke-RestMethod "$Api/transfers/$_").status } | Group-Object | ForEach-Object { "$($_.Name)=$($_.Count)" }

Wait-Until { (Get-Balance 'TRANSIT') -eq 0 } 60 'TRANSIT zerar'
$total = ($accounts | ForEach-Object { Get-Balance $_ } | Measure-Object -Sum).Sum
$negative = @($accounts | Where-Object { (Get-Balance $_) -lt 0 }).Count
$recon = Invoke-RestMethod "$Projector/reconciliation?now=true"

Write-Host ""
Write-Host "Transferencias: $($ids.Count) ($($statuses -join ', '))"
Write-Host "Pendentes: $($pending.Count) | Soma das contas: $total (esperado 1000000) | Negativas: $negative | Reconciliacao ok: $($recon.ok)"
if ($pending.Count -eq 0 -and $total -eq 1000000 -and $negative -eq 0 -and $recon.ok) {
    Write-Host 'OK' -ForegroundColor Green
    exit 0
}
Write-Host "FALHOU: $($recon.problems -join '; ')" -ForegroundColor Red
exit 1
