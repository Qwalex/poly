# Регистрирует задачу Планировщика "polyhistory": при входе в Windows запускает scripts/run_server.ps1
# через run_server.vbs — так не появляется даже мелькающее окно консоли.
# Удалить: Unregister-ScheduledTask -TaskName polyhistory -Confirm:$false

$script = Join-Path $PSScriptRoot "run_server.vbs"
$action = New-ScheduledTaskAction -Execute "wscript.exe" -Argument "`"$script`""
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "polyhistory" -Action $action -Trigger $trigger -Settings $settings -Force `
    -Description "polyhistory: data collector and dashboard on http://127.0.0.1:8050" | Out-Null
Get-ScheduledTask -TaskName "polyhistory" | Select-Object TaskName, State
