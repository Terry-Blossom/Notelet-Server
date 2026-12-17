<#
.SYNOPSIS
  Notelet-Server をバックグラウンドで起動・停止・状態確認します。

.DESCRIPTION
  ポート・バインド・トークンは引数で未指定の場合、プロセス環境変数 → ユーザー環境変数
  （NOTELET_SERVER_PORT / NOTELET_SERVER_BIND / NOTELET_SERVER_TOKEN）の順で参照します。
  -Stop はまず通常終了（CloseMainWindow / taskkill without /F）を試み、
  GraceSeconds 秒以内に終了しない場合のみ強制終了します。
#>
[CmdletBinding()]
param(
    [string] $ExePath = (Join-Path $PSScriptRoot "Notelet-Server_windows_x64.exe"),
    [int] $Port = 0,
    [string] $Bind = "",
    [string] $Token = "",
    [int] $GraceSeconds = 5,
    [switch] $Stop,
    [switch] $Status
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

function Get-TargetProcesses {
    param([string] $ExecutablePath)
    $procName = [System.IO.Path]::GetFileNameWithoutExtension($ExecutablePath)
    $procs = Get-Process -Name $procName -ErrorAction SilentlyContinue
    if (-not $procs) { return @() }
    $resolved = $null
    if (Test-Path $ExecutablePath) {
        $resolved = (Resolve-Path $ExecutablePath).Path
    }
    if (-not $resolved) { return @($procs) }
    $matched = @()
    foreach ($p in $procs) {
        $pPath = $null
        try { $pPath = $p.Path } catch {}
        if (-not $pPath -or [string]::Equals($pPath, $resolved, [System.StringComparison]::OrdinalIgnoreCase)) {
            $matched += $p
        }
    }
    return $matched
}

function Stop-NoteletProcessGracefully {
    param([System.Diagnostics.Process[]] $Processes, [int] $TimeoutSeconds)
    if (-not $Processes -or $Processes.Count -eq 0) { return }
    foreach ($p in $Processes) {
        try {
            $closed = $p.CloseMainWindow()
            if (-not $closed) {
                $null = & taskkill.exe /PID $p.Id 2>$null
            }
        } catch {}
    }

    $deadline = (Get-Date).AddSeconds([Math]::Max(1, $TimeoutSeconds))
    while ((Get-Date) -lt $deadline) {
        $alive = @($Processes | Where-Object { -not $_.HasExited })
        if ($alive.Count -eq 0) { return }
        Start-Sleep -Milliseconds 250
        foreach ($a in $alive) { try { $a.Refresh() } catch {} }
    }

    $stillAlive = @($Processes | Where-Object { -not $_.HasExited })
    foreach ($p in $stillAlive) {
        Write-Warning "Process PID $($p.Id) did not exit within ${TimeoutSeconds}s; forcing stop."
        Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
    }
}

$procs = Get-TargetProcesses -ExecutablePath $ExePath

if ($Status) {
    if ($procs.Count -gt 0) {
        $procs | Select-Object Name, Id, StartTime | Format-Table -AutoSize
    } else {
        Write-Host "Notelet-Server is not running."
    }
    exit 0
}

if ($Stop) {
    if ($procs.Count -gt 0) {
        Stop-NoteletProcessGracefully -Processes $procs -TimeoutSeconds $GraceSeconds
        Write-Host "Stopped Notelet-Server ($($procs.Count) process)."
    } else {
        Write-Host "Notelet-Server is not running."
    }
    exit 0
}

if (-not (Test-Path $ExePath)) {
    throw "Executable not found: $ExePath"
}

if ($procs.Count -gt 0) {
    Write-Host "Notelet-Server is already running (PID: $($procs.Id -join ', '))."
    exit 0
}

if ($Port -le 0) {
    $envPort = Get-ConfigValue -EnvName "NOTELET_SERVER_PORT" -Default "8765"
    $parsedPort = 8765
    if (-not [int]::TryParse($envPort, [ref]$parsedPort) -or $parsedPort -le 0) {
        $parsedPort = 8765
    }
    $Port = $parsedPort
}

if ([string]::IsNullOrWhiteSpace($Bind)) {
    $Bind = Get-ConfigValue -EnvName "NOTELET_SERVER_BIND" -Default "0.0.0.0"
}

if ([string]::IsNullOrWhiteSpace($Token)) {
    $Token = Get-ConfigValue -EnvName "NOTELET_SERVER_TOKEN" -Default ""
}

$logDir = Join-Path $env:LOCALAPPDATA "Notelet-Server\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$stdoutLog = Join-Path $logDir "server.out.log"
$stderrLog = Join-Path $logDir "server.err.log"

$env:NOTELET_SERVER_PORT = "$Port"
$env:NOTELET_SERVER_BIND = $Bind
if (-not [string]::IsNullOrWhiteSpace($Token)) {
    $env:NOTELET_SERVER_TOKEN = $Token
}

$workDir = Split-Path -Parent (Resolve-Path $ExePath).Path
$p = Start-Process -FilePath $ExePath -WorkingDirectory $workDir -WindowStyle Hidden -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru
Write-Host "Started Notelet-Server in background (PID: $($p.Id), Bind: ${Bind}, Port: $Port, Logs: $logDir)."
