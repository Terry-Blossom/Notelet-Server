<#
.SYNOPSIS
  Windows タスク スケジューラに Notelet-Server の自動更新タスクを登録します。

.PARAMETER TaskName
  タスク名（既定: Notelet-Server-WeeklyUpdate）

.PARAMETER InstallPath
  Update-NoteletServer.ps1 が置かれたフォルダ（既定: このスクリプトと同じディレクトリ）

.PARAMETER ServerUrl
  稼働中サーバーのベース URL。空の場合は GitHub のみでバージョン判定します。

.EXAMPLE
  .\Register-NoteletServerUpdateTask.ps1 -ServerUrl "http://127.0.0.1:8765"
#>
[CmdletBinding()]
param(
    [string] $TaskName = "Notelet-Server-WeeklyUpdate",
    [string] $InstallPath = $PSScriptRoot,
    [string] $ServerUrl = "http://127.0.0.1:8765"
)

$ErrorActionPreference = "Stop"
$updateScript = Join-Path $InstallPath "Update-NoteletServer.ps1"
if (-not (Test-Path $updateScript)) {
    throw "Update script not found: $updateScript"
}

$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument @(
    "-NoProfile",
    "-ExecutionPolicy", "Bypass",
    "-File", "`"$updateScript`"",
    "-ServerUrl", "`"$ServerUrl`"",
    "-Restart"
) -WorkingDirectory $InstallPath

$trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At 3:00AM
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Force | Out-Null
Write-Host "Registered scheduled task: $TaskName"
