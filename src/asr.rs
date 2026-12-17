use crate::{security, AppState};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_WHISPER_URL: &str = "http://127.0.0.1:8178/inference";
const MAX_AUDIO_BYTES: usize = 50 * 1024 * 1024;
const ALLOWED_RESPONSE_FORMATS: &[&str] = &["json", "text", "srt", "verbose_json", "vtt"];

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

pub async fn transcribe_local_whisper(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<LocalAsrTranscribeRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;

    let audio_bytes = B64.decode(req.audio_base64.trim()).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("Invalid base64 audio: {e}") })),
        )
    })?;
    if audio_bytes.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "audio_base64 must not be empty" })),
        ));
    }
    if audio_bytes.len() > MAX_AUDIO_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({ "error": "Audio payload exceeds 50MB limit" })),
        ));
    }

    let response_format = validate_response_format(&req.response_format)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))))?;

    let raw_whisper_url = std::env::var("NOTELET_SERVER_WHISPER_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_WHISPER_URL.to_string());
    let whisper_url = security::validate_whisper_url(&raw_whisper_url).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        )
    })?;

    let safe_name = sanitize_file_name(&req.file_name);
    let mime = if req.mime_type.trim().is_empty() {
        "audio/wav"
    } else {
        req.mime_type.trim()
    };

    let part = reqwest::multipart::Part::bytes(audio_bytes)
        .file_name(safe_name)
        .mime_str(mime)
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("Invalid mime_type: {e}") })),
            )
        })?;

    let mut form = reqwest::multipart::Form::new()
        .part("file", part)
        .text("response_format", response_format);
    if !req.language.trim().is_empty() {
        form = form.text("language", req.language.trim().to_string());
    }
    if !req.prompt.trim().is_empty() {
        form = form.text("prompt", req.prompt.trim().to_string());
    }

    let resp = state
        .http_client
        .post(whisper_url)
        .timeout(Duration::from_secs(180))
        .multipart(form)
        .send()
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("Local whisper-server unreachable: {e}") })),
            )
        })?;

    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    let body_json: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "text": text }));
    if !status.is_success() {
        return Err((
            StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
            Json(body_json),
        ));
    }
    Ok(Json(body_json))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{build_router, ServerStore};
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    async fn post_asr(app: &axum::Router, payload: Value) -> (StatusCode, Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/api/asr/transcribe")
            .header("content-type", "application/json")
            .header("authorization", "Bearer tok")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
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

        let (st, body) = post_asr(&app, json!({ "audio_base64": "!!!not-base64!!!" })).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("Invalid base64"));

        let valid_b64 = B64.encode(b"RIFFtest");
        let (st, body) = post_asr(
            &app,
            json!({ "audio_base64": valid_b64, "mime_type": "not a valid mime" }),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("Invalid mime_type"));

        let (st, body) = post_asr(
            &app,
            json!({ "audio_base64": valid_b64, "response_format": "bogus" }),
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
        let (st, body) = post_asr(&app, json!({ "audio_base64": b64 })).await;
        assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(body["error"].as_str().unwrap().contains("50MB"));
    }
}
