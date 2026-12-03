<#
.SYNOPSIS
  Notelet-Server をバックグラウンドで起動・停止・状態確認します。
#>
[CmdletBinding()]
param(
    [string] $ExePath = (Join-Path $PSScriptRoot "Notelet-Server_windows_x64.exe"),
    [int] $Port = 8765,
    [string] $Bind = "0.0.0.0",
    [switch] $Stop,
    [switch] $Status
)

$ErrorActionPreference = "Stop"
$procName = [System.IO.Path]::GetFileNameWithoutExtension($ExePath)

if ($Status) {
    $procs = Get-Process -Name $procName -ErrorAction SilentlyContinue
    if ($procs) {
        $procs | Select-Object Name, Id, StartTime | Format-Table -AutoSize
    } else {
        Write-Host "Notelet-Server is not running."
    }
    exit 0
}

if ($Stop) {
    $procs = Get-Process -Name $procName -ErrorAction SilentlyContinue
    if ($procs) {
        $procs | Stop-Process -Force
        Write-Host "Stopped Notelet-Server ($($procs.Count) process)."
    } else {
        Write-Host "Notelet-Server is not running."
    }
    exit 0
}

if (-not (Test-Path $ExePath)) {
    throw "Executable not found: $ExePath"
}

$existing = Get-Process -Name $procName -ErrorAction SilentlyContinue
if ($existing) {
    Write-Host "Notelet-Server is already running (PID: $($existing.Id -join ', '))."
    exit 0
}

$logDir = Join-Path $env:LOCALAPPDATA "Notelet-Server\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$stdoutLog = Join-Path $logDir "server.out.log"
$stderrLog = Join-Path $logDir "server.err.log"

$env:NOTELET_SERVER_PORT = "$Port"
$env:NOTELET_SERVER_BIND = $Bind

$p = Start-Process -FilePath $ExePath -WindowStyle Hidden -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru
Write-Host "Started Notelet-Server in background (PID: $($p.Id), Port: $Port)."
