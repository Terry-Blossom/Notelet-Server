<#
.SYNOPSIS
  Windows タスク スケジューラに Notelet-Server の自動更新タスクを登録します。

.DESCRIPTION
  NOTELET_SERVER_TOKEN および NOTELET_SERVER_GITHUB_TOKEN はユーザー環境変数に設定して運用してください。
  実行時は非表示ウィンドウ（-WindowStyle Hidden）で起動し、再起動時は Start-NoteletServer.ps1 を通じて
  %LOCALAPPDATA%\Notelet-Server\logs へログ出力します。

.PARAMETER TaskName
  タスク名（既定: Notelet-Server-WeeklyUpdate）

.PARAMETER InstallPath
  Update-NoteletServer.ps1 が置かれたフォルダ（既定: このスクリプトと同じディレクトリ）

.PARAMETER ServerUrl
  稼働中サーバーのベース URL。空の場合は NOTELET_SERVER_PORT（既定 8765）を使用します。

.EXAMPLE
  .\Register-NoteletServerUpdateTask.ps1 -ServerUrl "http://127.0.0.1:8765"
#>
[CmdletBinding()]
param(
    [string] $TaskName = "Notelet-Server-WeeklyUpdate",
    [string] $InstallPath = $PSScriptRoot,
    [string] $ServerUrl = ""
)

$ErrorActionPreference = "Stop"

function Get-ConfigValue {
    param([string] $EnvName, [string] $Default = "")
    $procVal = [Environment]::GetEnvironmentVariable($EnvName, "Process")
    if (-not [string]::IsNullOrWhiteSpace($procVal)) { return $procVal.Trim() }
    $userVal = [Environment]::GetEnvironmentVariable($EnvName, "User")
    if (-not [string]::IsNullOrWhiteSpace($userVal)) { return $userVal.Trim() }
    return $Default
}

$updateScript = Join-Path $InstallPath "Update-NoteletServer.ps1"
if (-not (Test-Path $updateScript)) {
    throw "Update script not found: $updateScript"
}

if ([string]::IsNullOrWhiteSpace($ServerUrl)) {
    $envPort = Get-ConfigValue -EnvName "NOTELET_SERVER_PORT" -Default "8765"
    $parsedPort = 8765
    if (-not [int]::TryParse($envPort, [ref]$parsedPort) -or $parsedPort -le 0) {
        $parsedPort = 8765
    }
    $ServerUrl = "http://127.0.0.1:$parsedPort"
}

$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument @(
    "-NoProfile",
    "-WindowStyle", "Hidden",
    "-ExecutionPolicy", "Bypass",
    "-File", "`"$updateScript`"",
    "-ServerUrl", "`"$ServerUrl`"",
    "-Restart"
) -WorkingDirectory $InstallPath

$trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Sunday -At 3:00AM
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Highest

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Force | Out-Null
Write-Host "Registered scheduled task: $TaskName (ServerUrl: $ServerUrl)"
