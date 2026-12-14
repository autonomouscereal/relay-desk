[CmdletBinding()]
param([string]$TaskName = 'Relay Desk')

$ErrorActionPreference = 'Stop'
$platformRoot = Split-Path -Parent $PSScriptRoot
$runtimeRoot = Join-Path $platformRoot 'runtime'
$stopMarker = Join-Path $runtimeRoot 'SUPERVISOR_STOP'
New-Item -ItemType Directory -Path $runtimeRoot -Force | Out-Null
New-Item -ItemType File -Path $stopMarker -Force | Out-Null

$task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if ($task) {
    Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
}
Write-Output 'Relay Desk stop requested.'
