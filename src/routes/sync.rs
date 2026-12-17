use crate::models::{RemoteChatRecord, RemoteNote, SseMessage};
use crate::state::{ApiError, AppState, PeerIp};
use crate::store;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Deserialize)]
pub struct NotesSyncRequest {
    #[serde(default)]
    notes: Vec<RemoteNote>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Serialize)]
pub struct NotesSyncResponse {
    notes: Vec<RemoteNote>,
    cursor: Option<String>,
    accepted: Vec<String>,
    conflicts: Vec<store::NoteConflict>,
    failed: Vec<store::NoteFailure>,
    has_more: bool,
    protocol_version: u32,
}

pub async fn sync_notes(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Json(req): Json<NotesSyncRequest>,
) -> Result<Json<NotesSyncResponse>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let limit = req.limit.unwrap_or(500).clamp(1, 500);

    let batch = state
        .db
        .apply_sync_notes(&req.notes)
        .map_err(ApiError::internal)?;
    for note in &batch.mutated {
        state.publish_sse(SseMessage::change_from_note(note));
    }

    let (notes, max_sync_seq, has_more) = state
        .db
        .query_v1_notes(req.cursor.as_deref(), limit)
        .map_err(ApiError::internal)?;

    let new_cursor = notes
        .last()
        .map(|n| format!("seq:{}", n.sync_seq))
        .or_else(|| Some(format!("seq:{max_sync_seq}")));

    Ok(Json(NotesSyncResponse {
        notes,
        cursor: new_cursor,
        accepted: batch.accepted,
        conflicts: batch.conflicts,
        failed: batch.failed,
        has_more,
        protocol_version: 2,
    }))
}

pub async fn sync_manifest(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Json<store::ManifestResponse>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let manifest = state.db.get_manifest().map_err(ApiError::internal)?;
    Ok(Json(manifest))
}

pub async fn list_note_revisions(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let revisions = state.db.list_revisions(&id).map_err(ApiError::internal)?;
    Ok(Json(json!({
        "note_id": id,
        "revisions": revisions,
    })))
}

pub async fn restore_note_revision(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    AxumPath((id, rev_id)): AxumPath<(String, i64)>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let restored = state
        .db
        .restore_revision(&id, rev_id)
        .map_err(ApiError::internal)?;
    let Some(note) = restored else {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            format!("Revision not found: {id}#{rev_id}"),
        ));
    };
    state.publish_sse(SseMessage::change_from_note(&note));
    Ok(Json(json!({
        "ok": true,
        "note": note,
    })))
}

pub async fn get_note(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let note = state.db.get_note(&id).map_err(ApiError::internal)?;
    Ok(Json(json!({ "note": note })))
}

#[derive(Deserialize)]
pub struct ChatsSyncRequest {
    #[serde(default)]
    chats: Vec<RemoteChatRecord>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Serialize)]
pub struct ChatsSyncResponse {
    chats: Vec<RemoteChatRecord>,
    cursor: Option<String>,
    has_more: bool,
}

pub async fn sync_chats(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Json(req): Json<ChatsSyncRequest>,
) -> Result<Json<ChatsSyncResponse>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let limit = req.limit.unwrap_or(500).clamp(1, 500);

    let mutated = state
        .db
        .apply_sync_chats_v1(&req.chats)
        .map_err(ApiError::internal)?;
    for chat in &mutated {
        state.publish_sse(SseMessage::change_from_chat(chat));
    }

    let trimmed_cursor = req
        .cursor
        .as_deref()
        .map(str::trim)
        .filter(|c| !c.is_empty());
    let (chats, has_more) = state
        .db
        .query_v1_chats(trimmed_cursor, limit)
        .map_err(ApiError::internal)?;

    let new_cursor = chats
        .last()
        .map(|c| format!("{}|{}", c.updated_at, c.id))
        .or_else(|| trimmed_cursor.map(str::to_string));

    Ok(Json(ChatsSyncResponse {
        chats,
        cursor: new_cursor,
        has_more,
    }))
}
