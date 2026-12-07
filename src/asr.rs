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

pub async fn transcribe_local_whisper(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<LocalAsrTranscribeRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;

    let response_format = req.response_format.trim();
    if !ALLOWED_RESPONSE_FORMATS.contains(&response_format) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Unsupported response_format" })),
        ));
    }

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

    let mut safe_name: String = req
        .file_name
        .chars()
        .take(128)
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    while safe_name.contains("..") {
        safe_name = safe_name.replace("..", "_");
    }
    let safe_name = safe_name.trim_start_matches('.').to_string();

    let mime = if req.mime_type.trim().is_empty() {
        "audio/wav"
    } else {
        req.mime_type.trim()
    };

    let part = reqwest::multipart::Part::bytes(audio_bytes)
        .file_name(if safe_name.is_empty() {
            "audio.wav".to_string()
        } else {
            safe_name
        })
        .mime_str(mime)
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("Invalid mime_type: {e}") })),
            )
        })?;

    let mut form = reqwest::multipart::Form::new()
        .part("file", part)
        .text("response_format", response_format.to_string());
    if !req.language.trim().is_empty() {
        form = form.text("language", req.language.trim().to_string());
    }
    if !req.prompt.trim().is_empty() {
        form = form.text("prompt", req.prompt.trim().to_string());
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("HTTP client error: {e}") })),
            )
        })?;

    let resp = client
        .post(whisper_url)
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
