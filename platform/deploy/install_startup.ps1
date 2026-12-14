[CmdletBinding()]
param(
    [string]$TaskName = 'Relay Desk',
    [string]$PythonwPath = ''
)

$ErrorActionPreference = 'Stop'
$platformRoot = Split-Path -Parent $PSScriptRoot
$supervisor = Join-Path $PSScriptRoot 'supervisor.py'
if (-not $PythonwPath) {
    $found = Get-Command pythonw.exe -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($found) { $PythonwPath = $found.Source }
}

if (-not (Test-Path -LiteralPath $PythonwPath -PathType Leaf)) {
    throw "Python windowless executable not found: $PythonwPath"
}
if (-not (Test-Path -LiteralPath $supervisor -PathType Leaf)) {
    throw "Relay Desk supervisor not found: $supervisor"
}

$arguments = '"{0}"' -f $supervisor
$action = New-ScheduledTaskAction -Execute $PythonwPath -Argument $arguments -WorkingDirectory $platformRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 10 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -StartWhenAvailable

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Description 'Relay Desk coordination service and unattended agent dispatcher' `
    -Force | Out-Null

Start-ScheduledTask -TaskName $TaskName
Write-Output "Relay Desk startup task installed and started: $TaskName"
