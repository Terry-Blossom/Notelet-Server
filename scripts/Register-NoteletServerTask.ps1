<#
.SYNOPSIS
  Windows ログオン時に Notelet-Server をバックグラウンド自動起動するタスクを登録・解除します。

.DESCRIPTION
  認証トークン（NOTELET_SERVER_TOKEN）や GitHub トークン（NOTELET_SERVER_GITHUB_TOKEN）は
  コマンドライン引数には含めず、ユーザー環境変数に設定して Start-NoteletServer.ps1 から参照してください。
#>
[CmdletBinding()]
param(
    [string] $TaskName = "Notelet-Server-AutoStart",
    [string] $InstallPath = $PSScriptRoot,
    [int] $Port = 0,
    [string] $Bind = "",
    [switch] $Unregister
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

if ($Unregister) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Write-Host "Unregistered scheduled task: $TaskName"
    exit 0
}

$startScript = Join-Path $InstallPath "Start-NoteletServer.ps1"
if (-not (Test-Path $startScript)) {
    throw "Start script not found: $startScript"
}

if ($Port -le 0) {
    $envPort = Get-ConfigValue -EnvName "NOTELET_SERVER_PORT" -Default "8765"
    $parsedPort = 8765
    if ([int]::TryParse($envPort, [ref]$parsedPort) -and $parsedPort -gt 0) {
        $Port = $parsedPort
    } else {
        $Port = 8765
    }
}
if ([string]::IsNullOrWhiteSpace($Bind)) {
    $Bind = Get-ConfigValue -EnvName "NOTELET_SERVER_BIND" -Default "0.0.0.0"
}

$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument @(
    "-NoProfile",
    "-WindowStyle", "Hidden",
    "-ExecutionPolicy", "Bypass",
    "-File", "`"$startScript`"",
    "-Port", "$Port",
    "-Bind", "`"$Bind`""
) -WorkingDirectory $InstallPath

$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Write-Host "Registered scheduled task: $TaskName (Bind: ${Bind}, Port: $Port)"
