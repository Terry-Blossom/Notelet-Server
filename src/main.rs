use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tower_http::cors::CorsLayer;

mod mcp;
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
    data_file: PathBuf,
    token: Option<String>,
    store: Mutex<ServerStore>,
    pub(crate) update: update::UpdateService,
}

impl AppState {
    pub(crate) fn store_lock(&self) -> std::sync::MutexGuard<'_, ServerStore> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub fn new_for_test(token: Option<String>, store: ServerStore) -> Arc<Self> {
        Arc::new(Self {
            data_file: PathBuf::from("/tmp/notelet-server-test-store.json"),
            token,
            store: Mutex::new(store),
            update: update::UpdateService::from_env(),
        })
    }
    fn save(&self, guard: &ServerStore) -> Result<(), String> {
        if let Some(parent) = self.data_file.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("データディレクトリ作成失敗: {e}"))?;
        }
        let tmp = self.data_file.with_extension("json.tmp");
        let content = serde_json::to_string_pretty(guard)
            .map_err(|e| format!("JSONシリアライズ失敗: {e}"))?;
        fs::write(&tmp, content).map_err(|e| format!("一時ファイル書込失敗: {e}"))?;
        fs::rename(&tmp, &self.data_file).map_err(|e| format!("ファイル置換失敗: {e}"))?;
        Ok(())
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
        if provided == expected {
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

fn load_store(path: &PathBuf) -> ServerStore {
    let Ok(raw) = fs::read_to_string(path) else {
        return ServerStore::default();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

fn normalize_utc(raw: &str) -> String {
    DateTime::parse_from_rfc3339(raw.trim())
        .map(|dt| dt.with_timezone(&Utc).to_rfc3339())
        .unwrap_or_else(|_| raw.trim().to_string())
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
}

#[derive(Serialize)]
struct NotesSyncResponse {
    notes: Vec<RemoteNote>,
    cursor: Option<String>,
}

async fn sync_notes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<NotesSyncRequest>,
) -> Result<Json<NotesSyncResponse>, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;
    let mut guard = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let mut changed = false;

    for incoming in req.notes {
        let norm_ts = normalize_utc(&incoming.updated_at);
        let replace = match guard.notes.get(&incoming.id) {
            Some(existing) => norm_ts > normalize_utc(&existing.updated_at),
            None => true,
        };
        if replace {
            guard.notes.insert(
                incoming.id.clone(),
                RemoteNote {
                    updated_at: norm_ts,
                    ..incoming
                },
            );
            changed = true;
        }
    }

    if changed {
        state.save(&guard).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e })),
            )
        })?;
    }

    let mut all: Vec<RemoteNote> = guard.notes.values().cloned().collect();
    all.sort_by(|a, b| a.updated_at.cmp(&b.updated_at).then_with(|| a.id.cmp(&b.id)));

    let filtered: Vec<RemoteNote> = match req.cursor.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
        Some(raw) => {
            if let Some((ts, last_id)) = raw.split_once('|') {
                let norm_ts = normalize_utc(ts);
                all.into_iter()
                    .filter(|n| n.updated_at > norm_ts || (n.updated_at == norm_ts && n.id.as_str() > last_id))
                    .collect()
            } else {
                let norm_ts = normalize_utc(raw);
                all.into_iter().filter(|n| n.updated_at > norm_ts).collect()
            }
        }
        None => all,
    };

    let new_cursor = filtered
        .last()
        .map(|n| format!("{}|{}", n.updated_at, n.id))
        .or(req.cursor);

    Ok(Json(NotesSyncResponse {
        notes: filtered,
        cursor: new_cursor,
    }))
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
    let mut changed = false;

    for incoming in req.chats {
        let norm_ts = normalize_utc(&incoming.updated_at);
        let replace = match guard.chats.get(&incoming.id) {
            Some(existing) => norm_ts >= normalize_utc(&existing.updated_at),
            None => true,
        };
        if replace {
            guard.chats.insert(
                incoming.id.clone(),
                RemoteChatRecord {
                    updated_at: norm_ts,
                    ..incoming
                },
            );
            changed = true;
        }
    }

    if changed {
        state.save(&guard).map_err(|e| {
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
    let client = reqwest::Client::new();
    let mut builder = client.post(req.endpoint.trim()).json(&req.body);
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
    let data_file = data_dir.join("notelet-server-store.json");
    let store = load_store(&data_file);
    let token = std::env::var("NOTELET_SERVER_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let port: u16 = std::env::var("NOTELET_SERVER_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8765);
    let bind_host = std::env::var("NOTELET_SERVER_BIND").unwrap_or_else(|_| "0.0.0.0".to_string());
    let addr: SocketAddr = format!("{bind_host}:{port}")
        .parse()
        .expect("Invalid bind address");

    let state = Arc::new(AppState {
        data_file: data_file.clone(),
        token,
        store: Mutex::new(store),
        update: update::UpdateService::from_env(),
    });

    let app = Router::new()
        .route("/health", get(health))
        .route("/api/sync/notes", post(sync_notes))
        .route("/api/notes/:id", get(get_note))
        .route("/api/sync/chats", post(sync_chats))
        .route(
            "/api/presence",
            get(list_presence)
                .post(upsert_presence)
                .delete(delete_presence),
        )
        .route("/api/process/proxy", post(offload_process))
        .route("/api/update/check", get(update::update_check))
        .route("/mcp", post(mcp::handle_mcp))
        .layer(CorsLayer::permissive())
        .with_state(state);

    println!("Notelet-Server listening on http://{addr}");
    println!("Data store: {}", data_file.display());
    if let Ok(listener) = tokio::net::TcpListener::bind(addr).await {
        axum::serve(listener, app).await.expect("server failed");
    } else {
        eprintln!("Failed to bind {addr}");
        std::process::exit(1);
    }
}

#[cfg(test)]
pub fn build_test_router(token: Option<&str>, store: ServerStore) -> Router {
    let state = AppState::new_for_test(token.map(str::to_string), store);
    Router::new()
        .route("/mcp", post(mcp::handle_mcp))
        .with_state(state)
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
        },
    );
    ServerStore {
        notes,
        ..ServerStore::default()
    }
}
