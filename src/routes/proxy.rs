use crate::security;
use crate::state::{ApiError, AppState, PeerIp};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const PROXY_RETRY_AFTER_SECS: u64 = 5;

#[derive(Deserialize)]
pub struct OffloadProcessRequest {
    endpoint: String,
    #[serde(default)]
    api_key: String,
    body: Value,
}

/// Optional server-side offload proxy so mobile clients can delegate heavy LLM/ASR requests through the Windows host.
pub async fn offload_process(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Json(req): Json<OffloadProcessRequest>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let _permit = state
        .proxy_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            tracing::warn!(target: "audit", peer_ip = %peer_ip, status = 429, "proxy concurrency limit reached");
            ApiError::too_many_requests(
                "Too many concurrent proxy requests; retry later",
                PROXY_RETRY_AFTER_SECS,
            )
        })?;

    let target_url = security::validate_proxy_url_resolved(&req.endpoint, &state.proxy_allow_hosts)
        .await
        .map_err(|e| {
            tracing::warn!(target: "audit", peer_ip = %peer_ip, status = 403, reason = %e, "proxy target blocked");
            ApiError::new(StatusCode::FORBIDDEN, e)
        })?;

    let mut builder = state
        .http_client
        .post(target_url)
        .timeout(Duration::from_secs(120))
        .json(&req.body);
    if !req.api_key.trim().is_empty() {
        builder = builder.bearer_auth(req.api_key.trim());
    }
    let resp = builder
        .send()
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, format!("Upstream error: {e}")))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    let v: Value = serde_json::from_str(&text).unwrap_or_else(|_| {
        if !status.is_success() {
            if text.trim().is_empty() {
                json!({ "error": format!("Upstream returned HTTP {}", status.as_u16()) })
            } else {
                json!({ "error": text })
            }
        } else if text.trim().is_empty() {
            json!({})
        } else {
            json!({ "text": text })
        }
    });
    if !status.is_success() {
        return Err(ApiError::json(
            StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
            v,
        ));
    }
    Ok(Json(v))
}
