<#
.SYNOPSIS
  Windows ログオン時に Notelet-Server をバックグラウンド自動起動するタスクを登録・解除します。
#>
[CmdletBinding()]
param(
    [string] $TaskName = "Notelet-Server-AutoStart",
    [string] $InstallPath = $PSScriptRoot,
    [int] $Port = 8765,
    [switch] $Unregister
)

$ErrorActionPreference = "Stop"

if ($Unregister) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Write-Host "Unregistered scheduled task: $TaskName"
    exit 0
}

$startScript = Join-Path $InstallPath "Start-NoteletServer.ps1"
if (-not (Test-Path $startScript)) {
    throw "Start script not found: $startScript"
}

$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument @(
    "-NoProfile",
    "-WindowStyle", "Hidden",
    "-ExecutionPolicy", "Bypass",
    "-File", "`"$startScript`"",
    "-Port", "$Port"
) -WorkingDirectory $InstallPath

$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Write-Host "Registered scheduled task: $TaskName"
