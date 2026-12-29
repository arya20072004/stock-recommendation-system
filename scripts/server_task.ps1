# Sets up the Windows task that starts the team server when you sign in (docs/deploy/team-server.md).
#   scripts\server_task.ps1            create or replace the task (does not start it)
#   scripts\server_task.ps1 -Remove    delete it
# It runs as you, without administrator rights and without a window.
param(
    [string]$Name = 'StockRecs Web Server',
    [int]$Port = 8080,
    [string]$Log = 'logs\server\server.log',
    [switch]$Remove
)
$ErrorActionPreference = 'Stop'
if ($Remove) {
    Stop-ScheduledTask -TaskName $Name
    Unregister-ScheduledTask -TaskName $Name -Confirm:$false
    Write-Output "Removed: $Name"
    exit 0
}
$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root '.venv\Scripts\pythonw.exe'
if (-not (Test-Path $python)) { throw "Not found: $python" }
$user = "$env:USERDOMAIN\$env:USERNAME"
$action = New-ScheduledTaskAction -Execute $python -Argument "scripts\serve.py --port $Port --log `"$Log`"" -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $user
$trigger.Delay = 'PT30S'
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName $Name -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force `
    -Description 'Runs StockIntel for the team on 127.0.0.1 (scripts\serve.py).' | Out-Null
Write-Output "Set up: $Name (port $Port)"
