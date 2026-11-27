# Раньше регистрировал задачу Планировщика. Сервер теперь запускает Docker: docker compose up -d --build
# Удалить старую задачу, если она ещё есть: Unregister-ScheduledTask -TaskName polyhistory -Confirm:$false

$script = Join-Path $PSScriptRoot "run_server.vbs"
$action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument "`"$script`""
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "polyhistory" -Action $action -Trigger $trigger -Settings $settings -Force `
    -Description "polyhistory: data collector and dashboard on http://127.0.0.1:8050" | Out-Null
Get-ScheduledTask -TaskName "polyhistory" | Select-Object TaskName, State
