' Starts scripts\run_server.ps1 with no window at all (powershell -WindowStyle Hidden still flashes briefly).
' Used by the Task Scheduler task "polyhistory" (scripts\install_autostart.ps1).
Dim fso, dir
Set fso = CreateObject("Scripting.FileSystemObject")
dir = fso.GetParentFolderName(WScript.ScriptFullName)
CreateObject("WScript.Shell").Run "powershell.exe -NoProfile -ExecutionPolicy Bypass -File """ & dir & "\run_server.ps1""", 0, False
