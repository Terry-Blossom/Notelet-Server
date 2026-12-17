use crate::models::{format_utc_millis, normalize_utc, PresenceInfo, SseMessage};
use crate::state::{ApiError, AppState, PeerIp};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct PresenceUpsertRequest {
    pub note_id: String,
    pub device_id: String,
    pub device_name: String,
    #[serde(default)]
    pub heartbeat_at: String,
    #[serde(default)]
    pub force: bool,
}

pub async fn upsert_presence(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Json(req): Json<PresenceUpsertRequest>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let now = Utc::now();
    let heartbeat_at = if req.heartbeat_at.trim().is_empty() {
        format_utc_millis(now)
    } else {
        normalize_utc(&req.heartbeat_at)
    };
    let presence = PresenceInfo {
        note_id: req.note_id,
        device_id: req.device_id,
        device_name: req.device_name,
        heartbeat_at,
    };

    match state
        .db
        .upsert_presence_checked(&presence, req.force, state.presence_ttl_secs, now)
        .map_err(ApiError::internal)?
    {
        Ok(()) => {
            state.publish_sse(SseMessage::Presence {
                action: "upsert".to_string(),
                note_id: presence.note_id,
                device_id: presence.device_id,
                device_name: presence.device_name,
                heartbeat_at: presence.heartbeat_at,
            });
            Ok(Json(json!({ "ok": true })))
        }
        Err(active_presence) => Err(ApiError::json(
            StatusCode::CONFLICT,
            json!({
                "error": "別の端末がすでに録音中です",
                "active_presence": active_presence,
            }),
        )),
    }
}

#[derive(Deserialize)]
pub struct PresenceDeleteQuery {
    note_id: String,
    device_id: String,
}

pub async fn delete_presence(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Query(q): Query<PresenceDeleteQuery>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let deleted = state
        .db
        .delete_presence_if_owner(&q.note_id, &q.device_id)
        .map_err(ApiError::internal)?;
    if deleted {
        state.publish_sse(SseMessage::Presence {
            action: "delete".to_string(),
            note_id: q.note_id,
            device_id: q.device_id,
            device_name: String::new(),
            heartbeat_at: format_utc_millis(Utc::now()),
        });
    }
    Ok(Json(json!({ "ok": true })))
}

pub async fn list_presence(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let list = state
        .db
        .list_presences(state.presence_ttl_secs, Utc::now())
        .map_err(ApiError::internal)?;
    Ok(Json(json!({ "presences": list })))
}
