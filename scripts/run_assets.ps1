# Надзиратель активов (ETH, SOL, XRP, золото). Сервер BTC на 8050 не трогает.
# Повторный запуск выходит: мьютекс другой, чем у scripts/run_server.ps1.

$Python = "C:\Users\qwazi\AppData\Local\hermes\hermes-agent\venv\Scripts\python.exe"
$Port = 8051

$mutex = New-Object System.Threading.Mutex($false, "polyhistory-assets")
if (-not $mutex.WaitOne(0)) { exit }

$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
Set-Location (Split-Path -Parent $PSScriptRoot)
New-Item -ItemType Directory -Force data | Out-Null

while ($true) {
    if (Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue) {
        Start-Sleep -Seconds 60
        continue
    }
    "$(Get-Date -Format s) assets: starting server" | Out-File -Append -Encoding utf8 data\assets-server.log
    cmd /c "`"$Python`" -m uvicorn app.asset_server:app --port $Port >> data\assets-server.out.log 2>> data\assets-server.log"
    "$(Get-Date -Format s) assets: server exited with code $LASTEXITCODE" | Out-File -Append -Encoding utf8 data\assets-server.log
    Start-Sleep -Seconds 10
}
