<#
.SYNOPSIS
  GitHub Releases から Notelet-Server (Windows x64) を取得して更新します。

.DESCRIPTION
  1. 稼働中サーバーの /health で現在バージョンを確認
  2. GitHub の最新リリースと比較
  3. 新しい場合は exe をダウンロードし、.new に保存後に入れ替え

.PARAMETER InstallPath
  更新対象の Notelet-Server_windows_x64.exe のパス（既定: スクリプトと同じフォルダ）

.PARAMETER ServerUrl
  起動中サーバーのベース URL（例: http://127.0.0.1:8765）。未指定時は GitHub のみ参照。

.PARAMETER Repo
  GitHub リポジトリ（owner/name）。既定: Terry-Blossom/Notelet-Server

.PARAMETER Force
  バージョン比較を行わず、最新アセットを常にダウンロードします。

.PARAMETER Restart
  更新後に新しい exe を同じパスから起動します。

.EXAMPLE
  .\Update-NoteletServer.ps1 -ServerUrl "http://127.0.0.1:8765"
#>
[CmdletBinding()]
param(
    [string] $InstallPath = (Join-Path $PSScriptRoot "Notelet-Server_windows_x64.exe"),
    [string] $ServerUrl = "",
    [string] $Repo = "Terry-Blossom/Notelet-Server",
    [switch] $Force,
    [switch] $Restart
)

$ErrorActionPreference = "Stop"
$assetName = "Notelet-Server_windows_x64.exe"

if ($Repo -notmatch '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$' -or $Repo -match '\.\.') {
    throw "Invalid repository format: $Repo"
}

function Compare-SemVer {
    param([string] $Left, [string] $Right)
    $l = ($Left.TrimStart("v") -split "\.") | ForEach-Object { [int]$_ }
    $r = ($Right.TrimStart("v") -split "\.") | ForEach-Object { [int]$_ }
    $max = [Math]::Max($l.Count, $r.Count)
    for ($i = 0; $i -lt $max; $i++) {
        $lv = if ($i -lt $l.Count) { $l[$i] } else { 0 }
        $rv = if ($i -lt $r.Count) { $r[$i] } else { 0 }
        if ($lv -gt $rv) { return 1 }
        if ($lv -lt $rv) { return -1 }
    }
    return 0
}

function Get-CurrentVersionFromServer {
    param([string] $BaseUrl)
    $health = Invoke-RestMethod -Uri "$BaseUrl/health" -Method Get
    return [string]$health.version
}

function Get-LatestRelease {
    param([string] $Repository)
    $uri = "https://api.github.com/repos/$Repository/releases/latest"
    $release = Invoke-RestMethod -Uri $uri -Headers @{ "User-Agent" = "Notelet-Server-Updater" }
    $asset = $release.assets | Where-Object { $_.name -eq $assetName } | Select-Object -First 1
    if (-not $asset) {
        throw "Release asset '$assetName' not found."
    }
    return [pscustomobject]@{
        Version     = ([string]$release.tag_name).TrimStart("v")
        DownloadUrl = [string]$asset.browser_download_url
        ReleaseUrl  = [string]$release.html_url
    }
}

$current = "0.0.0"
if ($ServerUrl) {
    $base = $ServerUrl.TrimEnd("/")
    try {
        $current = Get-CurrentVersionFromServer -BaseUrl $base
    }
    catch {
        Write-Warning "サーバーからバージョンを取得できませんでした: $_"
    }
}

$latest = Get-LatestRelease -Repository $Repo
Write-Host "Current: $current"
Write-Host "Latest:  $($latest.Version) ($($latest.ReleaseUrl))"

if (-not $Force -and (Compare-SemVer $latest.Version $current) -le 0) {
    Write-Host "Already up to date."
    exit 0
}

$dlUri = [System.Uri]$latest.DownloadUrl
$allowedDownloadHosts = @(
    "github.com",
    "objects.githubusercontent.com",
    "release-assets.githubusercontent.com"
)
if ($dlUri.Scheme -ne "https" -or ($allowedDownloadHosts -notcontains $dlUri.Host.ToLowerInvariant())) {
    throw "Blocked untrusted download URL: $($latest.DownloadUrl)"
}

$installDir = Split-Path -Parent $InstallPath
if (-not (Test-Path $installDir)) {
    New-Item -ItemType Directory -Path $installDir | Out-Null
}

$tmpNew = "$InstallPath.new"
$tmpDl = "$InstallPath.download"

Write-Host "Downloading..."
Invoke-WebRequest -Uri $latest.DownloadUrl -OutFile $tmpDl -UseBasicParsing

$procName = [System.IO.Path]::GetFileNameWithoutExtension($InstallPath)
$running = Get-Process -Name $procName -ErrorAction SilentlyContinue
if ($running) {
    Write-Host "Stopping running process: $procName"
    $running | Stop-Process -Force
    Start-Sleep -Seconds 1
}

Move-Item -Force -Path $tmpDl -Destination $tmpNew
if (Test-Path $InstallPath) {
    Remove-Item -Force $InstallPath
}
Move-Item -Force -Path $tmpNew -Destination $InstallPath

Write-Host "Updated to $($latest.Version)"

if ($Restart) {
    Start-Process -FilePath $InstallPath
}
