[CmdletBinding()]
param([string]$TaskName = 'Relay Desk')

$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot 'stop.ps1') -TaskName $TaskName
$task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if ($task) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
}
Write-Output "Relay Desk startup task removed: $TaskName"
