<#
.SYNOPSIS
  GitHub Releases から Notelet-Server (Windows x64) を取得して検証・更新します。

.DESCRIPTION
  1. 稼働中サーバーの /health で現在バージョンを確認
  2. GitHub の最新リリースと比較（SemVer 2.0.0 プレリリース対応）
  3. 新しい場合は exe をダウンロードし、SHA256SUMS.txt アセットが存在すれば SHA-256 を検証
  4. 稼働中プロセスを通常終了（タイムアウト時のみ強制終了）し、ファイルロック再試行付きで入れ替え
  5. -Restart 指定時は同ディレクトリの Start-NoteletServer.ps1 でバックグラウンド起動（ログ統一）

.PARAMETER InstallPath
  更新対象の Notelet-Server_windows_x64.exe のパス（既定: スクリプトと同じフォルダ）

.PARAMETER ServerUrl
  起動中サーバーのベース URL（例: http://127.0.0.1:8765）。未指定時は GitHub のみ参照。

.PARAMETER Repo
  GitHub リポジトリ（owner/name）。既定: Terry-Blossom/Notelet-Server

.PARAMETER Force
  バージョン比較を行わず、最新アセットを常にダウンロードします。

.PARAMETER Restart
  更新後に Start-NoteletServer.ps1（無い場合は非表示＋ログ出力付き）で起動します。
#>
[CmdletBinding()]
param(
    [string] $InstallPath = (Join-Path $PSScriptRoot "Notelet-Server_windows_x64.exe"),
    [string] $ServerUrl = "",
    [string] $Repo = "Terry-Blossom/Notelet-Server",
    [int] $Port = 0,
    [string] $Bind = "",
    [string] $Token = "",
    [int] $GraceSeconds = 5,
    [switch] $Force,
    [switch] $Restart
)

$ErrorActionPreference = "Stop"
$assetName = "Notelet-Server_windows_x64.exe"
$checksumAssetName = "SHA256SUMS.txt"

function Get-ConfigValue {
    param([string] $EnvName, [string] $Default = "")
    $procVal = [Environment]::GetEnvironmentVariable($EnvName, "Process")
    if (-not [string]::IsNullOrWhiteSpace($procVal)) { return $procVal.Trim() }
    $userVal = [Environment]::GetEnvironmentVariable($EnvName, "User")
    if (-not [string]::IsNullOrWhiteSpace($userVal)) { return $userVal.Trim() }
    return $Default
}

function Parse-SemVer {
    param([string] $Raw)
    $cleaned = $Raw.Trim().TrimStart("v", "V")
    $withoutBuild = ($cleaned -split "\+", 2)[0]
    $parts = $withoutBuild -split "-", 2
    $coreStr = $parts[0]
    $preStr = if ($parts.Count -gt 1) { $parts[1] } else { "" }

    $core = @()
    foreach ($seg in ($coreStr -split "\.")) {
        if ([string]::IsNullOrWhiteSpace($seg)) { continue }
        $num = [int64]0
        if ([int64]::TryParse($seg, [ref]$num)) {
            $core += $num
        } else {
            $core += [int64]0
        }
    }

    $pre = $null
    if (-not [string]::IsNullOrWhiteSpace($preStr)) {
        $pre = @($preStr -split "\.")
    }

    return [pscustomobject]@{
        Core = $core
        Pre  = $pre
    }
}

function Compare-PreReleaseIdent {
    param([string] $Left, [string] $Right)
    $lNum = $Left -match "^\d+$"
    $rNum = $Right -match "^\d+$"
    if ($lNum -and $rNum) {
        $lv = [System.Numerics.BigInteger]::Parse($Left)
        $rv = [System.Numerics.BigInteger]::Parse($Right)
        if ($lv -gt $rv) { return 1 }
        if ($lv -lt $rv) { return -1 }
        return [string]::CompareOrdinal($Left, $Right)
    }
    if ($lNum -and -not $rNum) { return -1 }
    if (-not $lNum -and $rNum) { return 1 }
    return [string]::CompareOrdinal($Left, $Right)
}

function Compare-SemVer {
    param([string] $Left, [string] $Right)
    $l = Parse-SemVer $Left
    $r = Parse-SemVer $Right
    $max = [Math]::Max($l.Core.Count, $r.Core.Count)
    for ($i = 0; $i -lt $max; $i++) {
        $lv = if ($i -lt $l.Core.Count) { $l.Core[$i] } else { [int64]0 }
        $rv = if ($i -lt $r.Core.Count) { $r.Core[$i] } else { [int64]0 }
        if ($lv -gt $rv) { return 1 }
        if ($lv -lt $rv) { return -1 }
    }
    if ($null -eq $l.Pre -and $null -eq $r.Pre) { return 0 }
    if ($null -eq $l.Pre -and $null -ne $r.Pre) { return 1 }
    if ($null -ne $l.Pre -and $null -eq $r.Pre) { return -1 }

    $minPre = [Math]::Min($l.Pre.Count, $r.Pre.Count)
    for ($i = 0; $i -lt $minPre; $i++) {
        $cmp = Compare-PreReleaseIdent $l.Pre[$i] $r.Pre[$i]
        if ($cmp -ne 0) { return $cmp }
    }
    if ($l.Pre.Count -gt $r.Pre.Count) { return 1 }
    if ($l.Pre.Count -lt $r.Pre.Count) { return -1 }
    return 0
}

function Get-CurrentVersionFromServer {
    param([string] $BaseUrl, [string] $BearerToken)
    $headers = @{}
    if ($BearerToken) { $headers["Authorization"] = "Bearer $BearerToken" }
    $health = Invoke-RestMethod -Uri "$BaseUrl/health" -Headers $headers -Method Get
    return [string]$health.version
}

function Get-GitHubHeaders {
    param([string] $GitHubToken, [bool] $ForAsset = $false)
    $headers = @{
        "User-Agent" = "Notelet-Server-Updater"
        "Accept"     = if ($ForAsset) { "application/octet-stream" } else { "application/vnd.github+json" }
    }
    if (-not [string]::IsNullOrWhiteSpace($GitHubToken)) {
        $headers["Authorization"] = "Bearer $GitHubToken"
    }
    return $headers
}

function Get-LatestRelease {
    param([string] $Repository, [string] $GitHubToken)
    $uri = "https://api.github.com/repos/$Repository/releases/latest"
    $headers = Get-GitHubHeaders -GitHubToken $GitHubToken
    $release = Invoke-RestMethod -Uri $uri -Headers $headers
    $asset = $release.assets | Where-Object { $_.name -eq $assetName } | Select-Object -First 1
    if (-not $asset) {
        throw "Release asset '$assetName' not found."
    }
    $checksumAsset = $release.assets | Where-Object { $_.name -eq $checksumAssetName } | Select-Object -First 1
    return [pscustomobject]@{
        Version     = ([string]$release.tag_name).Trim().TrimStart("v", "V")
        DownloadUrl = [string]$asset.browser_download_url
        ChecksumUrl = if ($checksumAsset) { [string]$checksumAsset.browser_download_url } else { "" }
        ReleaseUrl  = [string]$release.html_url
    }
}

function Get-ExpectedSha256 {
    param([string] $SumsPath, [string] $TargetFileName)
    $lines = Get-Content -Path $SumsPath -Encoding UTF8
    foreach ($line in $lines) {
        $trimmed = $line.Trim()
        if ([string]::IsNullOrWhiteSpace($trimmed)) { continue }
        if ($trimmed -match "^([0-9a-fA-F]{64})\s+\*?(.+)$") {
            $hash = $Matches[1].ToLowerInvariant()
            $filePart = $Matches[2].Trim()
            $baseName = [System.IO.Path]::GetFileName($filePart)
            if ([string]::Equals($filePart, $TargetFileName, [System.StringComparison]::OrdinalIgnoreCase) -or
                [string]::Equals($baseName, $TargetFileName, [System.StringComparison]::OrdinalIgnoreCase)) {
                return $hash
            }
        }
    }
    return ""
}

function Stop-NoteletProcessGracefully {
    param([string] $ExecutablePath, [int] $TimeoutSeconds)
    $procName = [System.IO.Path]::GetFileNameWithoutExtension($ExecutablePath)
    $running = @(Get-Process -Name $procName -ErrorAction SilentlyContinue)
    if ($running.Count -eq 0) { return }

    Write-Host "Stopping running process gracefully: $procName"
    foreach ($p in $running) {
        try {
            $closed = $p.CloseMainWindow()
            if (-not $closed) {
                $null = & taskkill.exe /PID $p.Id 2>$null
            }
        } catch {}
    }

    $deadline = (Get-Date).AddSeconds([Math]::Max(1, $TimeoutSeconds))
    while ((Get-Date) -lt $deadline) {
        $alive = @($running | Where-Object { -not $_.HasExited })
        if ($alive.Count -eq 0) { return }
        Start-Sleep -Milliseconds 250
        foreach ($a in $alive) { try { $a.Refresh() } catch {} }
    }

    $stillAlive = @($running | Where-Object { -not $_.HasExited })
    foreach ($p in $stillAlive) {
        Write-Warning "Process PID $($p.Id) did not exit within ${TimeoutSeconds}s; forcing stop."
        Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
    }
    Start-Sleep -Milliseconds 500
}

function Invoke-WithRetry {
    param([scriptblock] $Action, [int] $MaxAttempts = 10, [int] $DelayMs = 500)
    for ($attempt = 1; $attempt -le $MaxAttempts; $attempt++) {
        try {
            & $Action
            return
        }
        catch [System.IO.IOException], [System.UnauthorizedAccessException] {
            if ($attempt -ge $MaxAttempts) { throw }
            Write-Warning "File is locked (attempt $attempt/$MaxAttempts); retrying in ${DelayMs}ms..."
            Start-Sleep -Milliseconds $DelayMs
        }
    }
}

if ([string]::IsNullOrWhiteSpace($Token)) {
    $Token = Get-ConfigValue -EnvName "NOTELET_SERVER_TOKEN" -Default ""
}
$githubToken = Get-ConfigValue -EnvName "NOTELET_SERVER_GITHUB_TOKEN" -Default ""

if ($Port -le 0) {
    if (-not [string]::IsNullOrWhiteSpace($ServerUrl)) {
        try {
            $uriObj = [System.Uri]$ServerUrl
            if ($uriObj.Port -gt 0) { $Port = $uriObj.Port }
        } catch {}
    }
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

$current = "0.0.0"
if ($ServerUrl) {
    $base = $ServerUrl.TrimEnd("/")
    try {
        $current = Get-CurrentVersionFromServer -BaseUrl $base -BearerToken $Token
    }
    catch {
        Write-Warning "サーバーからバージョンを取得できませんでした: $_"
    }
}

$latest = Get-LatestRelease -Repository $Repo -GitHubToken $githubToken
Write-Host "Current: $current"
Write-Host "Latest:  $($latest.Version) ($($latest.ReleaseUrl))"

if (-not $Force -and (Compare-SemVer $latest.Version $current) -le 0) {
    Write-Host "Already up to date."
    exit 0
}

$installDir = Split-Path -Parent $InstallPath
if (-not (Test-Path $installDir)) {
    New-Item -ItemType Directory -Path $installDir | Out-Null
}

$tmpNew = "$InstallPath.new"
$tmpDl = "$InstallPath.download"
$tmpSha = "$InstallPath.sha256"

$dlHeaders = Get-GitHubHeaders -GitHubToken $githubToken -ForAsset $true

try {
    Write-Host "Downloading $assetName..."
    Invoke-WebRequest -Uri $latest.DownloadUrl -Headers $dlHeaders -OutFile $tmpDl -UseBasicParsing

    if (-not [string]::IsNullOrWhiteSpace($latest.ChecksumUrl)) {
        Write-Host "Verifying SHA-256 checksum..."
        Invoke-WebRequest -Uri $latest.ChecksumUrl -Headers $dlHeaders -OutFile $tmpSha -UseBasicParsing
        $expected = Get-ExpectedSha256 -SumsPath $tmpSha -TargetFileName $assetName
        if ([string]::IsNullOrWhiteSpace($expected)) {
            throw "Checksum entry for '$assetName' not found in $checksumAssetName."
        }
        $actual = (Get-FileHash -Path $tmpDl -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actual -ne $expected) {
            throw "SHA-256 mismatch for '$assetName' (expected $expected, got $actual)."
        }
        Write-Host "SHA-256 verified: $actual"
    } else {
        Write-Warning "$checksumAssetName asset not found in release; skipping checksum verification."
    }

    Stop-NoteletProcessGracefully -ExecutablePath $InstallPath -TimeoutSeconds $GraceSeconds

    Invoke-WithRetry -Action { Move-Item -Force -Path $tmpDl -Destination $tmpNew }
    if (Test-Path $InstallPath) {
        Invoke-WithRetry -Action { Remove-Item -Force -Path $InstallPath }
    }
    Invoke-WithRetry -Action { Move-Item -Force -Path $tmpNew -Destination $InstallPath }

    Write-Host "Updated to $($latest.Version)"
}
finally {
    foreach ($tempFile in @($tmpDl, $tmpSha, $tmpNew)) {
        if (Test-Path $tempFile) {
            Remove-Item -Force -Path $tempFile -ErrorAction SilentlyContinue
        }
    }
}

if ($Restart) {
    if (-not [string]::IsNullOrWhiteSpace($Token)) {
        $env:NOTELET_SERVER_TOKEN = $Token
    }
    $startScript = Join-Path $PSScriptRoot "Start-NoteletServer.ps1"
    if (-not (Test-Path $startScript)) {
        $startScript = Join-Path $installDir "Start-NoteletServer.ps1"
    }
    if (Test-Path $startScript) {
        & $startScript -ExePath $InstallPath -Port $Port -Bind $Bind
    } else {
        $logDir = Join-Path $env:LOCALAPPDATA "Notelet-Server\logs"
        New-Item -ItemType Directory -Force -Path $logDir | Out-Null
        $stdoutLog = Join-Path $logDir "server.out.log"
        $stderrLog = Join-Path $logDir "server.err.log"
        $env:NOTELET_SERVER_PORT = "$Port"
        $env:NOTELET_SERVER_BIND = $Bind
        $p = Start-Process -FilePath $InstallPath -WorkingDirectory $installDir -WindowStyle Hidden -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru
        Write-Host "Restarted Notelet-Server in background (PID: $($p.Id), Bind: ${Bind}, Port: $Port, Logs: $logDir)."
    }
}
