# Запускает read-only аудит внутри poly-app-1 на ssh poly и сохраняет отчёт в reports\YYYY-MM-DD_audit.md
# Использование: powershell -File scripts\analytics\pull_audit.ps1 [-Days 7] [-Strategy momoney]
param(
    [double]$Days = 0,
    [string]$Strategy = "",
    [switch]$Compact,
    [string]$Remote = "poly",
    [string]$Container = "poly-app-1"
)

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$root = Resolve-Path (Join-Path $here "..\..")
$reports = Join-Path $root "reports"
New-Item -ItemType Directory -Force -Path $reports | Out-Null

$stage = "/tmp/analytics_$([guid]::NewGuid().ToString('N').Substring(0,8))"
Write-Host "Копирую скрипты на $Remote ..."
ssh $Remote "mkdir -p $stage"
scp -q "$here\_common.py" "$here\audit_all.py" "$here\loss_autopsy.py" "$here\copy_slippage_audit.py" "${Remote}:$stage/"
ssh $Remote "docker exec $Container mkdir -p /tmp/analytics && docker cp $stage/. ${Container}:/tmp/analytics/ && rm -rf $stage"

$daysArg = ""
if ($Days -gt 0) { $daysArg = "--days $Days" }
# -Compact: короткие таблицы (меньше токенов при чтении отчёта)
$auditExtra = ""
$copyExtra = ""
if ($Compact) { $auditExtra = "--compact"; $copyExtra = "--active-only" }
$stamp = Get-Date -Format "yyyy-MM-dd_HHmm"
$out = Join-Path $reports "${stamp}_audit.md"

$parts = @()
$parts += (ssh $Remote "docker exec $Container python /tmp/analytics/audit_all.py $daysArg --format md $auditExtra")
$parts += ""
$parts += (ssh $Remote "docker exec $Container python /tmp/analytics/copy_slippage_audit.py $daysArg $copyExtra")
if ($Strategy) {
    $parts += ""
    $parts += (ssh $Remote "docker exec $Container python /tmp/analytics/loss_autopsy.py --strategy $Strategy $daysArg")
}
[System.IO.File]::WriteAllText($out, ($parts -join "`n"), (New-Object System.Text.UTF8Encoding($false)))
Write-Host "Отчёт: $out"
