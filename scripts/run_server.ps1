# Надзиратель сервера polyhistory: запускает uvicorn и перезапускает при падении.
# Если порт уже занят (сервер запущен вручную), ждёт и подхватывает, когда тот остановится.
# Запускается задачей Планировщика "polyhistory" при входе в Windows через run_server.vbs
# (scripts/install_autostart.ps1).

$Python = "C:\Users\qwazi\AppData\Local\hermes\hermes-agent\venv\Scripts\python.exe"
$Port = 8050

# Один надзиратель на пользователя: повторный запуск задачи просто выходит.
$mutex = New-Object System.Threading.Mutex($false, "polyhistory-supervisor")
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
    "$(Get-Date -Format s) supervisor: starting server" | Out-File -Append -Encoding utf8 data\server.log
    cmd /c "`"$Python`" -m uvicorn app.main:app --port $Port >> data\server.out.log 2>> data\server.log"
    "$(Get-Date -Format s) supervisor: server exited with code $LASTEXITCODE" | Out-File -Append -Encoding utf8 data\server.log
    Start-Sleep -Seconds 10
}
