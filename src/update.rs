use crate::state::{ApiError, AppState, PeerIp};
use axum::{extract::State, http::HeaderMap, Json};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[cfg(test)]
const DEFAULT_UPDATE_REPO: &str = "Terry-Blossom/Notelet-Server";
const WINDOWS_ASSET: &str = "Notelet-Server_windows_x64.exe";
const CACHE_TTL: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, Serialize)]
pub struct UpdateCheckResponse {
    pub current_version: String,
    pub latest_version: Option<String>,
    pub update_available: bool,
    pub release_url: Option<String>,
    pub download_url: Option<String>,
    pub checked_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedLatest {
    fetched_at: Instant,
    payload: LatestRelease,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct LatestRelease {
    version: String,
    release_url: String,
    download_url: String,
}

#[derive(Debug, Deserialize)]
struct GithubRelease {
    tag_name: String,
    html_url: String,
    assets: Vec<GithubAsset>,
}

#[derive(Debug, Deserialize)]
struct GithubAsset {
    name: String,
    browser_download_url: String,
}

pub struct UpdateService {
    client: reqwest::Client,
    api_base: String,
    repo: String,
    enabled: bool,
    github_token: Option<String>,
    cache: Mutex<Option<CachedLatest>>,
}

impl UpdateService {
    pub fn from_config(enabled: bool, repo: String, github_token: Option<String>) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            api_base: "https://api.github.com".to_string(),
            repo,
            enabled,
            github_token,
            cache: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub fn from_env() -> Self {
        let enabled = std::env::var("NOTELET_SERVER_UPDATE_CHECK")
            .ok()
            .map(|v| v.trim() != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or(true);
        let repo = std::env::var("NOTELET_SERVER_UPDATE_REPO")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_UPDATE_REPO.to_string());
        let github_token = std::env::var("NOTELET_SERVER_GITHUB_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self::from_config(enabled, repo, github_token)
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(api_base: String, repo: String, enabled: bool) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            api_base,
            repo,
            enabled,
            github_token: None,
            cache: Mutex::new(None),
        }
    }

    pub async fn check(&self) -> UpdateCheckResponse {
        let current = env!("CARGO_PKG_VERSION").to_string();
        let checked_at = chrono::Utc::now().to_rfc3339();
        if !self.enabled {
            return UpdateCheckResponse {
                current_version: current,
                latest_version: None,
                update_available: false,
                release_url: None,
                download_url: None,
                checked_at,
                error: Some("update check disabled".to_string()),
            };
        }
        match self.latest_release().await {
            Ok(latest) => {
                let latest_version = normalize_tag(&latest.version);
                let update_available = version_gt(&latest_version, &current);
                UpdateCheckResponse {
                    current_version: current,
                    latest_version: Some(latest_version),
                    update_available,
                    release_url: Some(latest.release_url),
                    download_url: Some(latest.download_url),
                    checked_at,
                    error: None,
                }
            }
            Err(e) => UpdateCheckResponse {
                current_version: current,
                latest_version: None,
                update_available: false,
                release_url: None,
                download_url: None,
                checked_at,
                error: Some(e),
            },
        }
    }

    async fn latest_release(&self) -> Result<LatestRelease, String> {
        {
            let guard = self.cache.lock().await;
            if let Some(cached) = guard.as_ref() {
                if cached.fetched_at.elapsed() < CACHE_TTL {
                    return Ok(cached.payload.clone());
                }
            }
        }
        let url = format!(
            "{}/repos/{}/releases/latest",
            self.api_base.trim_end_matches('/'),
            self.repo
        );
        let mut req = self
            .client
            .get(&url)
            .header("accept", "application/vnd.github+json")
            .header(
                "user-agent",
                concat!("Notelet-Server/", env!("CARGO_PKG_VERSION")),
            );
        if let Some(token) = self.github_token.as_deref() {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                req = req.header("authorization", format!("Bearer {trimmed}"));
            }
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("GitHub API error: {e}"))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Err("No GitHub release published yet".to_string());
        }
        if !resp.status().is_success() {
            return Err(format!("GitHub API returned {}", resp.status()));
        }
        let release: GithubRelease = resp
            .json()
            .await
            .map_err(|e| format!("GitHub API parse error: {e}"))?;
        let asset = release
            .assets
            .iter()
            .find(|a| a.name == WINDOWS_ASSET)
            .ok_or_else(|| format!("Release asset not found: {WINDOWS_ASSET}"))?;
        let payload = LatestRelease {
            version: normalize_tag(&release.tag_name),
            release_url: release.html_url,
            download_url: asset.browser_download_url.clone(),
        };
        let mut guard = self.cache.lock().await;
        *guard = Some(CachedLatest {
            fetched_at: Instant::now(),
            payload: payload.clone(),
        });
        Ok(payload)
    }
}

pub async fn update_check(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let result = state.update.check().await;
    Ok(Json(serde_json::to_value(result).unwrap_or(json!({}))))
}

pub fn normalize_tag(raw: &str) -> String {
    raw.trim().trim_start_matches(['v', 'V']).to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedSemVer {
    core: Vec<u64>,
    prerelease: Option<Vec<String>>,
}

fn parse_semver(raw: &str) -> ParsedSemVer {
    let normalized = normalize_tag(raw);
    let without_build = normalized.split('+').next().unwrap_or("");
    let (core_str, pre_str) = match without_build.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (without_build, None),
    };
    let core = core_str
        .split('.')
        .filter(|p| !p.is_empty())
        .map(|p| p.parse::<u64>().unwrap_or(0))
        .collect();
    let prerelease = pre_str
        .filter(|p| !p.is_empty())
        .map(|p| p.split('.').map(str::to_string).collect());
    ParsedSemVer { core, prerelease }
}

fn cmp_prerelease_ident(a: &str, b: &str) -> std::cmp::Ordering {
    let a_num = !a.is_empty() && a.bytes().all(|c| c.is_ascii_digit());
    let b_num = !b.is_empty() && b.bytes().all(|c| c.is_ascii_digit());
    match (a_num, b_num) {
        (true, true) => {
            let av = a.parse::<u128>().unwrap_or(0);
            let bv = b.parse::<u128>().unwrap_or(0);
            av.cmp(&bv).then_with(|| a.cmp(b))
        }
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (false, false) => a.cmp(b),
    }
}

fn compare_semver(left: &str, right: &str) -> std::cmp::Ordering {
    let a = parse_semver(left);
    let b = parse_semver(right);
    let len = a.core.len().max(b.core.len());
    for i in 0..len {
        let av = *a.core.get(i).unwrap_or(&0);
        let bv = *b.core.get(i).unwrap_or(&0);
        match av.cmp(&bv) {
            std::cmp::Ordering::Equal => continue,
            non_eq => return non_eq,
        }
    }
    match (&a.prerelease, &b.prerelease) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(ap), Some(bp)) => {
            let min_len = ap.len().min(bp.len());
            for i in 0..min_len {
                match cmp_prerelease_ident(&ap[i], &bp[i]) {
                    std::cmp::Ordering::Equal => continue,
                    non_eq => return non_eq,
                }
            }
            ap.len().cmp(&bp.len())
        }
    }
}

#[cfg(test)]
pub fn parse_version_parts(raw: &str) -> Vec<u64> {
    parse_semver(raw).core
}

pub fn version_gt(candidate: &str, current: &str) -> bool {
    compare_semver(candidate, current) == std::cmp::Ordering::Greater
}

#[cfg(test)]
pub(crate) fn parse_github_release(body: &str) -> Result<LatestRelease, String> {
    let release: GithubRelease =
        serde_json::from_str(body).map_err(|e| format!("parse error: {e}"))?;
    let asset = release
        .assets
        .iter()
        .find(|a| a.name == WINDOWS_ASSET)
        .ok_or_else(|| format!("asset missing: {WINDOWS_ASSET}"))?;
    Ok(LatestRelease {
        version: normalize_tag(&release.tag_name),
        release_url: release.html_url,
        download_url: asset.browser_download_url.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_gt_compares_semver_parts() {
        assert!(version_gt("0.2.0", "0.1.9"));
        assert!(!version_gt("0.1.0", "0.1.0"));
        assert!(!version_gt("0.1.0", "0.2.0"));
        assert!(version_gt("0.2.0", "0.2.0-rc1"));
        assert!(!version_gt("0.2.0-rc1", "0.2.0"));
        assert!(version_gt("0.2.0-rc2", "0.2.0-rc1"));
        assert!(version_gt("0.2.0-rc.10", "0.2.0-rc.2"));
        assert!(version_gt("0.2.0-alpha.1", "0.2.0-alpha"));
        assert!(version_gt("0.2.0-beta", "0.2.0-alpha.9"));
        assert!(version_gt("0.2.0-rc1", "0.1.9"));
        assert!(version_gt("0.2.0-alpha", "0.2.0-1"));
        assert!(!version_gt("0.2.0+build.2", "0.2.0+build.1"));
        assert_eq!(parse_version_parts("v0.2.0-rc1+meta"), vec![0, 2, 0]);
        assert_eq!(normalize_tag("V1.2.3-rc1"), "1.2.3-rc1");
    }

    #[test]
    fn normalize_tag_strips_v_prefix() {
        assert_eq!(normalize_tag("v1.2.3"), "1.2.3");
    }

    #[test]
    fn parse_github_release_extracts_windows_asset() {
        let raw = r#"{
            "tag_name": "v0.2.0",
            "html_url": "https://github.com/example/release",
            "assets": [
                {
                    "name": "Notelet-Server_windows_x64.exe",
                    "browser_download_url": "https://example.com/download.exe"
                }
            ]
        }"#;
        let parsed = parse_github_release(raw).unwrap();
        assert_eq!(parsed.version, "0.2.0");
        assert_eq!(parsed.download_url, "https://example.com/download.exe");
    }
}
