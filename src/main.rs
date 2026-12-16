use axum::{
    extract::{DefaultBodyLimit, Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    cmp::Ordering,
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tower_http::cors::CorsLayer;

mod asr;
mod mcp;
mod security;
mod store;
mod update;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteNote {
    pub id: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub device_id: String,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub sync_seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteChatRecord {
    pub id: String,
    pub kind: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceInfo {
    pub note_id: String,
    pub device_id: String,
    pub device_name: String,
    pub heartbeat_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServerStore {
    notes: BTreeMap<String, RemoteNote>,
    chats: BTreeMap<String, RemoteChatRecord>,
    presences: BTreeMap<String, PresenceInfo>,
}

pub struct AppState {
    db: store::SqliteStore,
    proxy_allow_hosts: Vec<String>,
    token: Option<String>,
    store: Mutex<ServerStore>,
    pub(crate) update: update::UpdateService,
}

impl AppState {
    pub(crate) fn store_lock(&self) -> std::sync::MutexGuard<'_, ServerStore> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn mutate_active_note<F>(
        &self,
        note_id: &str,
        reason: &str,
        force_allow_clear: bool,
        mutator: F,
    ) -> Result<Option<store::NoteMutationOutcome>, String>
    where
        F: FnOnce(&RemoteNote, String) -> RemoteNote,
    {
        let mut guard = self.store.lock().unwrap_or_else(|e| e.into_inner());
        let outcome = self
            .db
            .mutate_active_note(note_id, reason, force_allow_clear, mutator)?;
        if let Some(store::NoteMutationOutcome::Accepted(ref stored)) = outcome {
            guard.notes.insert(stored.id.clone(), stored.clone());
        }
        Ok(outcome)
    }

    #[cfg(test)]
    pub fn new_for_test(token: Option<String>, mut store: ServerStore) -> Arc<Self> {
        let db = store::SqliteStore::open_in_memory().expect("in-memory sqlite");
        let all_notes: Vec<RemoteNote> = store.notes.values().cloned().collect();
        let all_chats: Vec<RemoteChatRecord> = store.chats.values().cloned().collect();
        db.seed_notes_for_test(&all_notes).expect("seed notes");
        let _ = db.upsert_chats(&all_chats);
        let loaded = db.load_snapshot().expect("load seeded snapshot");
        store.notes = loaded.notes;
        Arc::new(Self {
            db,
            proxy_allow_hosts: security::load_allow_hosts_from_env(),
            token,
            store: Mutex::new(store),
            update: update::UpdateService::from_env(),
        })
    }

    fn check_auth(&self, headers: &HeaderMap) -> Result<(), (StatusCode, Json<Value>)> {
        let Some(expected) = &self.token else {
            return Ok(());
        };
        let auth = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let provided = auth.strip_prefix("Bearer ").unwrap_or(auth).trim();
        if security::constant_time_eq(provided, expected) {
            Ok(())
        } else {
            Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid or missing Bearer token" })),
            ))
        }
    }
}

fn default_data_dir() -> PathBuf {
    if let Ok(custom) = std::env::var("NOTELET_SERVER_DATA_DIR") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("Notelet-Server")
}



pub(crate) fn format_utc_millis(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub(crate) fn parse_rfc3339_utc(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

pub(crate) fn normalize_utc(raw: &str) -> String {
    parse_rfc3339_utc(raw)
        .map(format_utc_millis)
        .unwrap_or_else(|| raw.trim().to_string())
}

pub(crate) fn compare_timestamps(a: &str, b: &str) -> Ordering {
    match (parse_rfc3339_utc(a), parse_rfc3339_utc(b)) {
        (Some(da), Some(db)) => da.cmp(&db),
        _ => a.trim().cmp(b.trim()),
    }
}

async fn health() -> impl IntoResponse {
    Json(json!({
        "ok": true,
        "service": "notelet-server",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

#[derive(Deserialize)]
struct NotesSyncRequest {
    #[serde(default)]
    notes: Vec<RemoteNote>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Serialize)]
struct NotesSyncResponse {
    notes: Vec<RemoteNote>,
    cursor: Option<String>,
    accepted: Vec<String>,
    conflicts: Vec<store::NoteConflict>,
    failed: Vec<store::NoteFailure>,
    has_more: bool,
    protocol_version: u32,
}

async fn sync_notes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<NotesSyncRequest>,
) -> Result<Json<NotesSyncResponse>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let limit = req.limit.unwrap_or(500).clamp(1, 500);
    let mut guard = state.store.lock().unwrap_or_else(|e| e.into_inner());

    let batch = state.db.apply_sync_notes(&req.notes).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        )
    })?;

    for note in &batch.mutated {
        guard.notes.insert(note.id.clone(), note.clone());
    }

    let max_sync_seq = state.db.max_sync_seq().map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        )
    })?;

    let all: Vec<RemoteNote> = guard.notes.values().cloned().collect();
    let mut filtered: Vec<RemoteNote> =
        match req.cursor.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
            Some(raw) if raw.starts_with("seq:") => {
                let last_seq = raw
                    .strip_prefix("seq:")
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .map(|n| n.max(0))
                    .unwrap_or(0);
                all.into_iter().filter(|n| n.sync_seq > last_seq).collect()
            }
            Some(raw) => {
                if let Some((ts, last_id)) = raw.split_once('|') {
                    all.into_iter()
                        .filter(|n| match compare_timestamps(&n.updated_at, ts) {
                            Ordering::Greater => true,
                            Ordering::Equal => n.id.as_str() > last_id,
                            Ordering::Less => false,
                        })
                        .collect()
                } else {
                    all.into_iter()
                        .filter(|n| compare_timestamps(&n.updated_at, raw) == Ordering::Greater)
                        .collect()
                }
            }
            None => all.into_iter().filter(|n| n.sync_seq > 0).collect(),
        };

    filtered.sort_by(|a, b| a.sync_seq.cmp(&b.sync_seq).then_with(|| a.id.cmp(&b.id)));
    let has_more = filtered.len() > limit;
    if has_more {
        filtered.truncate(limit);
    }

    let new_cursor = filtered
        .last()
        .map(|n| format!("seq:{}", n.sync_seq))
        .or_else(|| Some(format!("seq:{max_sync_seq}")));

    Ok(Json(NotesSyncResponse {
        notes: filtered,
        cursor: new_cursor,
        accepted: batch.accepted,
        conflicts: batch.conflicts,
        failed: batch.failed,
        has_more,
        protocol_version: 2,
    }))
}

async fn sync_manifest(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<store::ManifestResponse>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let max_sync_seq = state.db.max_sync_seq().map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        )
    })?;
    let mut items: Vec<store::ManifestItem> = guard
        .notes
        .values()
        .map(|n| store::ManifestItem {
            id: n.id.clone(),
            updated_at: n.updated_at.clone(),
            deleted: n.deleted,
            sync_seq: n.sync_seq,
            seg_cnt: store::segment_count(&n.payload),
        })
        .collect();
    items.sort_by(|a, b| a.sync_seq.cmp(&b.sync_seq).then_with(|| a.id.cmp(&b.id)));
    Ok(Json(store::ManifestResponse {
        max_sync_seq,
        items,
    }))
}

async fn list_note_revisions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let revisions = state.db.list_revisions(&id).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        )
    })?;
    Ok(Json(json!({
        "note_id": id,
        "revisions": revisions,
    })))
}

async fn restore_note_revision(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath((id, rev_id)): AxumPath<(String, i64)>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let mut guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let restored = state.db.restore_revision(&id, rev_id).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e })),
        )
    })?;
    let Some(note) = restored else {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("Revision not found: {id}#{rev_id}") })),
        ));
    };
    guard.notes.insert(note.id.clone(), note.clone());
    Ok(Json(json!({
        "ok": true,
        "note": note,
    })))
}

async fn get_note(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    Ok(Json(json!({ "note": guard.notes.get(&id) })))
}

#[derive(Deserialize)]
struct ChatsSyncRequest {
    #[serde(default)]
    chats: Vec<RemoteChatRecord>,
}

#[derive(Serialize)]
struct ChatsSyncResponse {
    chats: Vec<RemoteChatRecord>,
}

async fn sync_chats(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ChatsSyncRequest>,
) -> Result<Json<ChatsSyncResponse>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let mut guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let mut changed_chats: Vec<RemoteChatRecord> = Vec::new();

    for incoming in req.chats {
        let norm_ts = normalize_utc(&incoming.updated_at);
        let replace = match guard.chats.get(&incoming.id) {
            Some(existing) => norm_ts >= normalize_utc(&existing.updated_at),
            None => true,
        };
        if replace {
            let chat = RemoteChatRecord {
                updated_at: norm_ts,
                ..incoming
            };
            guard.chats.insert(chat.id.clone(), chat.clone());
            changed_chats.push(chat);
        }
    }

    if !changed_chats.is_empty() {
        state.db.upsert_chats(&changed_chats).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e })),
            )
        })?;
    }

    let chats: Vec<RemoteChatRecord> = guard.chats.values().cloned().collect();
    Ok(Json(ChatsSyncResponse { chats }))
}

async fn upsert_presence(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(presence): Json<PresenceInfo>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let mut guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let _ = state.db.upsert_presence(&presence);
    guard.presences.insert(presence.note_id.clone(), presence);
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct PresenceDeleteQuery {
    note_id: String,
    device_id: String,
}

async fn delete_presence(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<PresenceDeleteQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let mut guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(cur) = guard.presences.get(&q.note_id) {
        if cur.device_id == q.device_id {
            guard.presences.remove(&q.note_id);
            let _ = state.db.delete_presence(&q.note_id);
        }
    }
    Ok(Json(json!({ "ok": true })))
}

async fn list_presence(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let list: Vec<PresenceInfo> = guard.presences.values().cloned().collect();
    Ok(Json(json!({ "presences": list })))
}

#[derive(Deserialize)]
struct OffloadProcessRequest {
    endpoint: String,
    #[serde(default)]
    api_key: String,
    body: Value,
}

/// Optional server-side offload proxy so mobile clients can delegate heavy LLM/ASR requests through the Windows host over Tailscale.
async fn offload_process(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<OffloadProcessRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let target_url = security::validate_proxy_url(&req.endpoint, &state.proxy_allow_hosts).map_err(|e| {
        (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": e })),
        )
    })?;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(120))
        .build()
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("HTTP client error: {e}") })),
            )
        })?;
    let mut builder = client.post(target_url).json(&req.body);
    if !req.api_key.trim().is_empty() {
        builder = builder.bearer_auth(req.api_key.trim());
    }
    let resp = builder.send().await.map_err(|e| {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("Upstream error: {e}") })),
        )
    })?;
    let status = resp.status();
    let v: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    if !status.is_success() {
        return Err((
            StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
            Json(v),
        ));
    }
    Ok(Json(v))
}

#[tokio::main]
async fn main() {
    let data_dir = default_data_dir();
    let legacy_json = data_dir.join("notelet-server-store.json");
    let db_path = data_dir.join("notelet-server.db");
    let db = store::SqliteStore::open(&db_path).expect("failed to open SQLite store");
    match db.migrate_from_json_if_needed(&legacy_json) {
        Ok(true) => println!("Migrated legacy JSON store to SQLite: {}", db_path.display()),
        Ok(false) => {}
        Err(e) => eprintln!("Warning: legacy JSON migration skipped: {e}"),
    }
    let store = db.load_snapshot().unwrap_or_default();
    let token = std::env::var("NOTELET_SERVER_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if token.is_none() {
        eprintln!("WARNING: NOTELET_SERVER_TOKEN is not set; API and MCP endpoints are unauthenticated.");
    }

    let port: u16 = std::env::var("NOTELET_SERVER_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8765);
    let bind_host = std::env::var("NOTELET_SERVER_BIND").unwrap_or_else(|_| "0.0.0.0".to_string());
    let addr: SocketAddr = format!("{bind_host}:{port}")
        .parse()
        .expect("Invalid bind address");

    let state = Arc::new(AppState {
        db,
        proxy_allow_hosts: security::load_allow_hosts_from_env(),
        token,
        store: Mutex::new(store),
        update: update::UpdateService::from_env(),
    });

    let app = Router::new()
        .route("/health", get(health))
        .route("/api/sync/notes", post(sync_notes))
        .route("/api/sync/manifest", get(sync_manifest))
        .route("/api/notes/:id", get(get_note))
        .route("/api/notes/:id/revisions", get(list_note_revisions))
        .route(
            "/api/notes/:id/revisions/:rev_id/restore",
            post(restore_note_revision),
        )
        .route("/api/sync/chats", post(sync_chats))
        .route(
            "/api/presence",
            get(list_presence)
                .post(upsert_presence)
                .delete(delete_presence),
        )
        .route("/api/process/proxy", post(offload_process))
        .route("/api/asr/transcribe", post(asr::transcribe_local_whisper))
        .route("/api/update/check", get(update::update_check))
        .route("/mcp", post(mcp::handle_mcp))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .layer(CorsLayer::permissive())
        .with_state(state);

    println!("Notelet-Server listening on http://{addr}");
    println!("Data store (SQLite): {}", db_path.display());
    if let Ok(listener) = tokio::net::TcpListener::bind(addr).await {
        axum::serve(listener, app).await.expect("server failed");
    } else {
        eprintln!("Failed to bind {addr}");
        std::process::exit(1);
    }
}

#[cfg(test)]
pub fn build_test_router_with_state(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/api/sync/notes", post(sync_notes))
        .route("/api/sync/manifest", get(sync_manifest))
        .route("/api/notes/:id", get(get_note))
        .route("/api/notes/:id/revisions", get(list_note_revisions))
        .route(
            "/api/notes/:id/revisions/:rev_id/restore",
            post(restore_note_revision),
        )
        .route("/api/process/proxy", post(offload_process))
        .route("/api/asr/transcribe", post(asr::transcribe_local_whisper))
        .route("/mcp", post(mcp::handle_mcp))
        .with_state(state)
}

#[cfg(test)]
pub fn build_test_router(token: Option<&str>, store: ServerStore) -> Router {
    let state = AppState::new_for_test(token.map(str::to_string), store);
    build_test_router_with_state(state)
}

#[cfg(test)]
pub fn test_store_with_notes() -> ServerStore {
    let mut notes = BTreeMap::new();
    notes.insert(
        "note-a".to_string(),
        RemoteNote {
            id: "note-a".to_string(),
            updated_at: "2025-01-02T00:00:00Z".to_string(),
            deleted: false,
            device_id: "dev".to_string(),
            payload: json!({
                "id": "note-a",
                "title": "ミーティング",
                "created_at": "2025-01-02T00:00:00Z",
                "folder_id": "work",
                "folder_name": "仕事",
                "summary": "キーワード要約",
                "tags": ["sync"],
                "participants": ["Alice"],
                "segments": [{ "speaker": "Alice", "text": "hello" }],
            }),
            sync_seq: 0,
        },
    );
    notes.insert(
        "note-deleted".to_string(),
        RemoteNote {
            id: "note-deleted".to_string(),
            updated_at: "2025-01-01T00:00:00Z".to_string(),
            deleted: true,
            device_id: "dev".to_string(),
            payload: json!({ "id": "note-deleted", "title": "削除済み" }),
            sync_seq: 0,
        },
    );
    ServerStore {
        notes,
        ..ServerStore::default()
    }
}

#[cfg(test)]
mod security_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn proxy_blocks_ssrf_to_metadata_ip() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let req = Request::builder()
            .method("POST")
            .uri("/api/process/proxy")
            .header("content-type", "application/json")
            .header("authorization", "Bearer tok")
            .body(Body::from(
                json!({
                    "endpoint": "http://169.254.169.254/latest/meta-data/",
                    "body": {}
                })
                .to_string(),
            ))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn asr_transcribe_requires_auth_and_validates_empty_audio() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let unauth = Request::builder()
            .method("POST")
            .uri("/api/asr/transcribe")
            .header("content-type", "application/json")
            .body(Body::from(json!({ "audio_base64": "" }).to_string()))
            .unwrap();
        assert_eq!(app.clone().oneshot(unauth).await.unwrap().status(), StatusCode::UNAUTHORIZED);

        let empty = Request::builder()
            .method("POST")
            .uri("/api/asr/transcribe")
            .header("content-type", "application/json")
            .header("authorization", "Bearer tok")
            .body(Body::from(json!({ "audio_base64": "" }).to_string()))
            .unwrap();
        assert_eq!(app.oneshot(empty).await.unwrap().status(), StatusCode::BAD_REQUEST);
    }
}

#[cfg(test)]
mod sync_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    async fn json_request(
        app: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        let req = match body {
            Some(b) => req
                .header("content-type", "application/json")
                .body(Body::from(b.to_string()))
                .unwrap(),
            None => req.body(Body::empty()).unwrap(),
        };
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let parsed = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap_or(Value::Null)
        };
        (status, parsed)
    }

    #[tokio::test]
    async fn health_reports_v030() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let (status, body) = json_request(&app, "GET", "/health", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["version"], "0.3.0");
    }

    #[tokio::test]
    async fn sync_rejects_empty_segments_overwrite_and_accepts_explicit_clear() {
        let state = AppState::new_for_test(Some("tok".to_string()), test_store_with_notes());
        let app = build_test_router_with_state(state.clone());

        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "note-a",
                    "updated_at": "2026-01-01T00:00:00Z",
                    "deleted": false,
                    "device_id": "android",
                    "payload": {
                        "id": "note-a",
                        "title": "上書き試行",
                        "segments": []
                    }
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["protocol_version"], 2);
        assert_eq!(res["accepted"], json!([]));
        assert_eq!(res["conflicts"].as_array().unwrap().len(), 1);
        assert_eq!(res["conflicts"][0]["id"], "note-a");
        assert_eq!(res["conflicts"][0]["reason"], "empty_segments_overwrite");
        assert_eq!(res["conflicts"][0]["note"]["payload"]["segments"].as_array().unwrap().len(), 1);

        let snap = state.db.load_snapshot().unwrap();
        assert_eq!(store::segment_count(&snap.notes["note-a"].payload), 1);
        assert_eq!(state.db.list_revisions("note-a").unwrap().len(), 0);

        // Explicit allow_clear_segments: true succeeds and control flag is stripped.
        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "note-a",
                    "updated_at": "2026-01-01T00:00:01.000Z",
                    "deleted": false,
                    "device_id": "pc",
                    "payload": {
                        "id": "note-a",
                        "title": "明示クリア",
                        "segments": [],
                        "allow_clear_segments": true
                    }
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["accepted"], json!(["note-a"]));
        assert_eq!(res["conflicts"], json!([]));

        let snap = state.db.load_snapshot().unwrap();
        assert_eq!(store::segment_count(&snap.notes["note-a"].payload), 0);
        assert!(snap.notes["note-a"].payload.get("allow_clear_segments").is_none());
        let revs = state.db.list_revisions("note-a").unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0].reason, "before_update");
        assert_eq!(revs[0].seg_cnt, 1);
    }

    #[tokio::test]
    async fn sync_stale_conflict_and_idempotent_accept() {
        let state = AppState::new_for_test(Some("tok".to_string()), test_store_with_notes());
        let app = build_test_router_with_state(state.clone());
        let initial_seq = state.db.load_snapshot().unwrap().notes["note-a"].sync_seq;

        // Stale timestamp -> conflict, DB untouched
        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "note-a",
                    "updated_at": "2025-01-01T23:59:59.999Z",
                    "deleted": false,
                    "device_id": "old",
                    "payload": { "id": "note-a", "title": "古い版", "segments": [{ "text": "old" }] }
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["accepted"], json!([]));
        assert_eq!(res["conflicts"][0]["reason"], "stale_timestamp");
        assert_eq!(res["conflicts"][0]["note"]["payload"]["title"], "ミーティング");
        assert_eq!(state.db.load_snapshot().unwrap().notes["note-a"].sync_seq, initial_seq);

        // Identical timestamp + identical payload (different RFC3339 offset) -> accepted idempotently
        let existing_payload = state.db.load_snapshot().unwrap().notes["note-a"].payload.clone();
        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "note-a",
                    "updated_at": "2025-01-02T09:00:00+09:00",
                    "deleted": false,
                    "device_id": "dev",
                    "payload": existing_payload
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["accepted"], json!(["note-a"]));
        assert_eq!(res["conflicts"], json!([]));
        assert_eq!(state.db.load_snapshot().unwrap().notes["note-a"].sync_seq, initial_seq);
        assert_eq!(state.db.list_revisions("note-a").unwrap().len(), 0);
    }

    #[tokio::test]
    async fn sync_empty_id_goes_to_failed() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "  ",
                    "updated_at": "2026-01-01T00:00:00Z",
                    "deleted": false,
                    "device_id": "dev",
                    "payload": {}
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["accepted"], json!([]));
        assert_eq!(res["failed"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn delete_records_before_delete_and_restore_recovers_note() {
        let state = AppState::new_for_test(Some("tok".to_string()), test_store_with_notes());
        let app = build_test_router_with_state(state.clone());

        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "note-a",
                    "updated_at": "2026-02-01T00:00:00Z",
                    "deleted": true,
                    "device_id": "pc",
                    "payload": { "id": "note-a", "title": "ミーティング" }
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["accepted"], json!(["note-a"]));
        let del_seq = state.db.load_snapshot().unwrap().notes["note-a"].sync_seq;

        let (status, _) = json_request(
            &app,
            "GET",
            "/api/notes/note-a/revisions",
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, rev_res) = json_request(
            &app,
            "GET",
            "/api/notes/note-a/revisions",
            Some("tok"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let revs = rev_res["revisions"].as_array().unwrap();
        assert_eq!(revs.len(), 1);
        assert_eq!(revs[0]["reason"], "before_delete");
        assert_eq!(revs[0]["seg_cnt"], 1);
        let rev_id = revs[0]["rev_id"].as_i64().unwrap();

        let (status, _) = json_request(
            &app,
            "POST",
            &format!("/api/notes/note-a/revisions/{rev_id}/restore"),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, _) = json_request(
            &app,
            "POST",
            "/api/notes/note-a/revisions/99999/restore",
            Some("tok"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, restore_res) = json_request(
            &app,
            "POST",
            &format!("/api/notes/note-a/revisions/{rev_id}/restore"),
            Some("tok"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(restore_res["ok"], true);
        let restored = &restore_res["note"];
        assert_eq!(restored["deleted"], false);
        assert!(restored["sync_seq"].as_i64().unwrap() > del_seq);
        assert_eq!(restored["payload"]["segments"].as_array().unwrap().len(), 1);
        assert!(restored["updated_at"].as_str().unwrap().ends_with('Z'));

        // Prior deleted state was also archived
        let revs_after = state.db.list_revisions("note-a").unwrap();
        assert_eq!(revs_after.len(), 2);
        assert_eq!(revs_after[0].reason, "before_restore");
        assert!(revs_after[0].deleted);
    }

    #[tokio::test]
    async fn sync_seq_pagination_and_legacy_mixed_timestamp_cursor() {
        let mut store = ServerStore::default();
        store.notes.insert(
            "n1".to_string(),
            RemoteNote {
                id: "n1".to_string(),
                updated_at: "2026-01-01T00:00:00.100000+00:00".to_string(),
                deleted: false,
                device_id: "pc".to_string(),
                payload: json!({ "title": "1" }),
                sync_seq: 0,
            },
        );
        store.notes.insert(
            "n2".to_string(),
            RemoteNote {
                id: "n2".to_string(),
                updated_at: "2026-01-01T00:00:00.200Z".to_string(),
                deleted: false,
                device_id: "pc".to_string(),
                payload: json!({ "title": "2" }),
                sync_seq: 0,
            },
        );
        store.notes.insert(
            "n3".to_string(),
            RemoteNote {
                id: "n3".to_string(),
                updated_at: "2026-01-01T00:00:00.300000+00:00".to_string(),
                deleted: false,
                device_id: "pc".to_string(),
                payload: json!({ "title": "3" }),
                sync_seq: 0,
            },
        );
        let app = build_test_router(Some("tok"), store);

        // Page 1 with limit=2
        let (status, p1) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({ "notes": [], "limit": 2 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(p1["notes"].as_array().unwrap().len(), 2);
        assert_eq!(p1["has_more"], true);
        assert_eq!(p1["cursor"], "seq:2");
        assert_eq!(p1["notes"][0]["id"], "n1");
        assert_eq!(p1["notes"][1]["id"], "n2");

        // Page 2 from seq:2
        let (status, p2) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({ "notes": [], "cursor": "seq:2", "limit": 2 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(p2["notes"].as_array().unwrap().len(), 1);
        assert_eq!(p2["has_more"], false);
        assert_eq!(p2["cursor"], "seq:3");
        assert_eq!(p2["notes"][0]["id"], "n3");

        // Legacy mixed timestamp cursor (+00:00 nanos vs Z millis) transitions to seq:
        let (status, legacy) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({ "notes": [], "cursor": "2026-01-01T00:00:00.100000Z|n1" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = legacy["notes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["n2", "n3"]);
        assert_eq!(legacy["cursor"], "seq:3");
        assert_eq!(legacy["has_more"], false);

        // Legacy cursor ahead of everything returns empty and transitions to seq:3
        let (status, ahead) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({ "notes": [], "cursor": "2027-01-01T00:00:00Z" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ahead["notes"], json!([]));
        assert_eq!(ahead["cursor"], "seq:3");
        assert_eq!(ahead["has_more"], false);
    }

    #[tokio::test]
    async fn manifest_requires_auth_and_omits_payload() {
        let app = build_test_router(Some("tok"), test_store_with_notes());
        let (status, _) = json_request(&app, "GET", "/api/sync/manifest", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) =
            json_request(&app, "GET", "/api/sync/manifest", Some("tok"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["max_sync_seq"], 2);
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert!(items[0].get("payload").is_none());
        assert_eq!(items[0]["id"], "note-deleted");
        assert_eq!(items[0]["seg_cnt"], 0);
        assert_eq!(items[1]["id"], "note-a");
        assert_eq!(items[1]["seg_cnt"], 1);
    }

    #[tokio::test]
    async fn sync_legacy_subms_timestamp_is_idempotent() {
        let mut store = ServerStore::default();
        let payload = json!({
            "id": "subms-1",
            "title": "legacy",
            "segments": [{ "text": "keep" }]
        });
        store.notes.insert(
            "subms-1".to_string(),
            RemoteNote {
                id: "subms-1".to_string(),
                updated_at: "2026-01-01T00:00:00.123456+00:00".to_string(),
                deleted: false,
                device_id: "pc".to_string(),
                payload: payload.clone(),
                sync_seq: 0,
            },
        );
        let state = AppState::new_for_test(Some("tok".to_string()), store);
        let app = build_test_router_with_state(state.clone());
        let initial_seq = state.db.load_snapshot().unwrap().notes["subms-1"].sync_seq;

        let (status, res) = json_request(
            &app,
            "POST",
            "/api/sync/notes",
            Some("tok"),
            Some(json!({
                "notes": [{
                    "id": "subms-1",
                    "updated_at": "2026-01-01T00:00:00.123456Z",
                    "deleted": false,
                    "device_id": "pc",
                    "payload": payload
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(res["accepted"], json!(["subms-1"]));
        assert_eq!(res["conflicts"], json!([]));
        assert_eq!(state.db.load_snapshot().unwrap().notes["subms-1"].sync_seq, initial_seq);
        assert_eq!(state.db.list_revisions("subms-1").unwrap().len(), 0);
    }
}
