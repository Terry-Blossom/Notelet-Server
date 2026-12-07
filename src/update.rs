use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::{security, AppState};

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
    repo: String,
    enabled: bool,
    cache: Mutex<Option<CachedLatest>>,
}

impl UpdateService {
    pub fn from_env() -> Self {
        let enabled = std::env::var("NOTELET_SERVER_UPDATE_CHECK")
            .ok()
            .map(|v| v.trim() != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or(true);
        let repo = match std::env::var("NOTELET_SERVER_UPDATE_REPO") {
            Ok(raw) if !raw.trim().is_empty() => match security::validate_github_repo(&raw) {
                Ok(valid) => valid,
                Err(e) => {
                    eprintln!("WARNING: Invalid NOTELET_SERVER_UPDATE_REPO ({e}); falling back to default.");
                    DEFAULT_UPDATE_REPO.to_string()
                }
            },
            _ => DEFAULT_UPDATE_REPO.to_string(),
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::limited(3))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            repo,
            enabled,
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
            "https://api.github.com/repos/{}/releases/latest",
            self.repo
        );
        let mut req = self.client.get(&url).header("accept", "application/vnd.github+json");
        if let Ok(token) = std::env::var("NOTELET_SERVER_GITHUB_TOKEN") {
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
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let result = state.update.check().await;
    Ok(Json(serde_json::to_value(result).unwrap_or(json!({}))))
}

pub fn normalize_tag(raw: &str) -> String {
    raw.trim().trim_start_matches('v').to_string()
}

pub fn parse_version_parts(raw: &str) -> Vec<u64> {
    normalize_tag(raw)
        .split('.')
        .map(|p| p.parse::<u64>().unwrap_or(0))
        .collect()
}

pub fn version_gt(candidate: &str, current: &str) -> bool {
    let a = parse_version_parts(candidate);
    let b = parse_version_parts(current);
    let len = a.len().max(b.len());
    for i in 0..len {
        let av = *a.get(i).unwrap_or(&0);
        let bv = *b.get(i).unwrap_or(&0);
        if av > bv {
            return true;
        }
        if av < bv {
            return false;
        }
    }
    false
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
