use crate::security;
use crate::state::{ApiError, AppState, PeerIp};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const MAX_AUDIO_BYTES: usize = 50 * 1024 * 1024;
const ALLOWED_RESPONSE_FORMATS: &[&str] = &["json", "text", "srt", "verbose_json", "vtt"];
const ASR_RETRY_AFTER_SECS: u64 = 5;
const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

#[derive(Deserialize)]
pub struct LocalAsrTranscribeRequest {
    pub audio_base64: String,
    #[serde(default = "default_file_name")]
    pub file_name: String,
    #[serde(default)]
    pub mime_type: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub prompt: String,
    #[serde(default = "default_response_format")]
    pub response_format: String,
}

fn default_file_name() -> String {
    "audio.wav".to_string()
}

fn default_response_format() -> String {
    "verbose_json".to_string()
}

pub(crate) fn sanitize_file_name(raw: &str) -> String {
    let base = raw.trim().rsplit(['/', '\\']).next().unwrap_or("");
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim_start_matches('.');
    if trimmed.is_empty() {
        "audio.wav".to_string()
    } else {
        trimmed.to_string()
    }
}

pub(crate) fn validate_response_format(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(default_response_format());
    }
    let lower = trimmed.to_ascii_lowercase();
    if ALLOWED_RESPONSE_FORMATS.contains(&lower.as_str()) {
        Ok(lower)
    } else {
        Err(format!(
            "Invalid response_format '{trimmed}'. Allowed: {}",
            ALLOWED_RESPONSE_FORMATS.join(", ")
        ))
    }
}

fn extract_idempotency_key(headers: &HeaderMap) -> Result<Option<String>, String> {
    let Some(val) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let raw = val
        .to_str()
        .map_err(|_| "Invalid Idempotency-Key header encoding".to_string())?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_IDEMPOTENCY_KEY_LEN {
        return Err(format!(
            "Idempotency-Key must be at most {MAX_IDEMPOTENCY_KEY_LEN} characters"
        ));
    }
    Ok(Some(trimmed.to_string()))
}

pub async fn transcribe_local_whisper(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Json(req): Json<LocalAsrTranscribeRequest>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;

    let idem_key = extract_idempotency_key(&headers)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e))?
        .map(|k| format!("asr:{k}"));

    if let Some(ref key) = idem_key {
        if let Some(cached_raw) = state
            .db
            .get_idempotency_response(key)
            .map_err(ApiError::internal)?
        {
            if let Ok(cached_json) = serde_json::from_str::<Value>(&cached_raw) {
                return Ok(Json(cached_json));
            }
        }
    }

    let audio_bytes = B64.decode(req.audio_base64.trim()).map_err(|e| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            format!("Invalid base64 audio: {e}"),
        )
    })?;
    if audio_bytes.is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "audio_base64 must not be empty",
        ));
    }
    if audio_bytes.len() > MAX_AUDIO_BYTES {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Audio payload exceeds 50MB limit",
        ));
    }

    let response_format = validate_response_format(&req.response_format)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, e))?;

    let whisper_url =
        security::validate_whisper_url(&state.whisper_url).map_err(ApiError::internal)?;

    let safe_name = sanitize_file_name(&req.file_name);
    let mime = if req.mime_type.trim().is_empty() {
        "audio/wav"
    } else {
        req.mime_type.trim()
    };

    let part = reqwest::multipart::Part::bytes(audio_bytes)
        .file_name(safe_name)
        .mime_str(mime)
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, format!("Invalid mime_type: {e}")))?;

    let mut form = reqwest::multipart::Form::new()
        .part("file", part)
        .text("response_format", response_format);
    if !req.language.trim().is_empty() {
        form = form.text("language", req.language.trim().to_string());
    }
    if !req.prompt.trim().is_empty() {
        form = form.text("prompt", req.prompt.trim().to_string());
    }

    let _permit = state
        .asr_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            tracing::warn!(target: "audit", peer_ip = %peer_ip, status = 429, "ASR concurrency limit reached");
            ApiError::too_many_requests(
                "Too many concurrent ASR requests; retry later",
                ASR_RETRY_AFTER_SECS,
            )
        })?;

    let resp = state
        .http_client
        .post(whisper_url)
        .timeout(Duration::from_secs(180))
        .multipart(form)
        .send()
        .await
        .map_err(|e| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                format!("Local whisper-server unreachable: {e}"),
            )
        })?;

    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    let body_json: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "text": text }));
    if !status.is_success() {
        return Err(ApiError::json(
            StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
            body_json,
        ));
    }

    if let Some(ref key) = idem_key {
        if let Ok(encoded) = serde_json::to_string(&body_json) {
            if let Err(e) = state.db.put_idempotency_response(key, &peer_ip, &encoded) {
                tracing::warn!(error = %e, "failed to persist ASR idempotency key");
            }
        }
    }

    Ok(Json(body_json))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::ServerStore;
    use crate::routes::build_router;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    async fn post_asr(
        app: &axum::Router,
        payload: Value,
        idem_key: Option<&str>,
    ) -> (StatusCode, Option<String>, Value) {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/api/asr/transcribe")
            .header("content-type", "application/json")
            .header("authorization", "Bearer tok");
        if let Some(k) = idem_key {
            builder = builder.header("idempotency-key", k);
        }
        let req = builder.body(Body::from(payload.to_string())).unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, retry_after, json)
    }

    #[test]
    fn sanitize_file_name_removes_paths_and_unsafe_chars() {
        assert_eq!(sanitize_file_name("meeting.wav"), "meeting.wav");
        assert_eq!(sanitize_file_name("../dir/会議 音声!.wav"), "______.wav");
        assert_eq!(sanitize_file_name("C:\\tmp\\clip (1).m4a"), "clip__1_.m4a");
        assert_eq!(sanitize_file_name("..."), "audio.wav");
        assert_eq!(sanitize_file_name("   "), "audio.wav");
    }

    #[test]
    fn validate_response_format_checks_allowed_values() {
        assert_eq!(validate_response_format("").unwrap(), "verbose_json");
        assert_eq!(validate_response_format("JSON").unwrap(), "json");
        assert_eq!(validate_response_format("text").unwrap(), "text");
        assert_eq!(validate_response_format("srt").unwrap(), "srt");
        assert_eq!(validate_response_format("vtt").unwrap(), "vtt");
        assert!(validate_response_format("xml").is_err());
    }

    #[tokio::test]
    async fn asr_rejects_invalid_base64_mime_and_response_format() {
        let state = AppState::new_for_test(Some("tok".to_string()), ServerStore::default());
        let app = build_router(state);

        let (st, _, body) =
            post_asr(&app, json!({ "audio_base64": "!!!not-base64!!!" }), None).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("Invalid base64"));

        let valid_b64 = B64.encode(b"RIFFtest");
        let (st, _, body) = post_asr(
            &app,
            json!({ "audio_base64": valid_b64, "mime_type": "not a valid mime" }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("Invalid mime_type"));

        let (st, _, body) = post_asr(
            &app,
            json!({ "audio_base64": valid_b64, "response_format": "bogus" }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("Invalid response_format"));
    }

    #[tokio::test]
    async fn asr_returns_413_above_50mb_within_72mb_body_limit() {
        let state = AppState::new_for_test(Some("tok".to_string()), ServerStore::default());
        let app = build_router(state);

        let oversized = vec![0u8; MAX_AUDIO_BYTES + 1];
        let b64 = B64.encode(&oversized);
        let (st, _, body) = post_asr(&app, json!({ "audio_base64": b64 }), None).await;
        assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(body["error"].as_str().unwrap().contains("50MB"));
    }

    #[tokio::test]
    async fn asr_idempotency_key_replays_without_calling_whisper_and_semaphore_returns_429() {
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_clone = hits.clone();
        let mock_whisper = axum::Router::new().route(
            "/inference",
            axum::routing::post(move || {
                let hits_clone = hits_clone.clone();
                async move {
                    let count = hits_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    Json(json!({ "text": format!("ok-{count}") }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, mock_whisper).await;
        });

        let mut state_inner = AppState::new_for_test_with_limits(
            Some("tok".to_string()),
            ServerStore::default(),
            1,
            2,
            10,
            crate::update::UpdateService::from_env(),
        );
        Arc::get_mut(&mut state_inner).unwrap().whisper_url =
            format!("http://127.0.0.1:{port}/inference");
        let app = build_router(state_inner.clone());
        let payload = json!({ "audio_base64": B64.encode(b"RIFFok") });

        let (st1, _, b1) = post_asr(&app, payload.clone(), Some("job-1")).await;
        assert_eq!(st1, StatusCode::OK);
        assert_eq!(b1["text"], "ok-1");

        // Replay hits SQLite cache without invoking Whisper again
        let (st2, _, b2) = post_asr(&app, payload.clone(), Some("job-1")).await;
        assert_eq!(st2, StatusCode::OK);
        assert_eq!(b2["text"], "ok-1");
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Exhaust semaphore -> 429 + Retry-After: 5
        let _held = state_inner
            .asr_semaphore
            .clone()
            .try_acquire_owned()
            .unwrap();
        let (st3, retry_after, _) = post_asr(&app, payload, Some("job-2")).await;
        assert_eq!(st3, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(retry_after.as_deref(), Some("5"));
    }
}
