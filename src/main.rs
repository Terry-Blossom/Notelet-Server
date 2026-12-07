use axum::{
    extract::{DefaultBodyLimit, Path as AxumPath, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};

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

    pub(crate) fn persist_notes(&self, notes: &[RemoteNote]) -> Result<(), String> {
        self.db.upsert_notes(notes)
    }

    #[cfg(test)]
    pub fn new_for_test(token: Option<String>, store: ServerStore) -> Arc<Self> {
        let db = store::SqliteStore::open_in_memory().expect("in-memory sqlite");
        let all_notes: Vec<RemoteNote> = store.notes.values().cloned().collect();
        let all_chats: Vec<RemoteChatRecord> = store.chats.values().cloned().collect();
        let _ = db.upsert_notes(&all_notes);
        let _ = db.upsert_chats(&all_chats);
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
            .unwrap_or("")
            .trim();
        let provided = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match provided {
            Some(token) if security::constant_time_eq(token, expected) => Ok(()),
            _ => Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid or missing Bearer token" })),
            )),
        }
    }
}

async fn add_security_headers(req: axum::extract::Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    resp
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
    let mut changed_notes: Vec<RemoteNote> = Vec::new();

    for incoming in req.notes {
        let norm_ts = normalize_utc(&incoming.updated_at);
        let replace = match guard.notes.get(&incoming.id) {
            Some(existing) => norm_ts > normalize_utc(&existing.updated_at),
            None => true,
        };
        if replace {
            let note = RemoteNote {
                updated_at: norm_ts,
                ..incoming
            };
            guard.notes.insert(note.id.clone(), note.clone());
            changed_notes.push(note);
        }
    }

    if !changed_notes.is_empty() {
        state.db.upsert_notes(&changed_notes).map_err(|e| {
            eprintln!("Failed to persist synced notes: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "Internal storage error" })),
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
            eprintln!("Failed to persist synced chats: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "Internal storage error" })),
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
    let resolved_addrs = security::resolve_and_validate_proxy_addrs(&target_url)
        .await
        .map_err(|e| {
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": e })),
            )
        })?;
    let mut client_builder = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(120))
        .redirect(reqwest::redirect::Policy::none());
    if let Some(host) = target_url.host_str() {
        let clean_host = host.trim_start_matches('[').trim_end_matches(']');
        if clean_host.parse::<std::net::IpAddr>().is_err() {
            client_builder = client_builder.resolve_to_addrs(clean_host, &resolved_addrs);
        }
    }
    let client = client_builder.build().map_err(|e| {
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
        eprintln!(
            "WARNING: NOTELET_SERVER_TOKEN is not set; API and MCP endpoints are unauthenticated. \
             Set NOTELET_SERVER_TOKEN or bind to 127.0.0.1 / your Tailscale IP."
        );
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

    let asr_routes = Router::new()
        .route("/api/asr/transcribe", post(asr::transcribe_local_whisper))
        .layer(DefaultBodyLimit::max(72 * 1024 * 1024));
    let sync_routes = Router::new()
        .route("/api/sync/notes", post(sync_notes))
        .route("/api/sync/chats", post(sync_chats))
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024));
    let proxy_mcp_routes = Router::new()
        .route("/api/process/proxy", post(offload_process))
        .route("/mcp", post(mcp::handle_mcp))
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024));
    let presence_routes = Router::new()
        .route(
            "/api/presence",
            get(list_presence)
                .post(upsert_presence)
                .delete(delete_presence),
        )
        .layer(DefaultBodyLimit::max(64 * 1024));

    let app = Router::new()
        .route("/health", get(health))
        .route("/api/notes/:id", get(get_note))
        .route("/api/update/check", get(update::update_check))
        .merge(asr_routes)
        .merge(sync_routes)
        .merge(proxy_mcp_routes)
        .merge(presence_routes)
        .layer(DefaultBodyLimit::max(4 * 1024 * 1024))
        .layer(middleware::from_fn(add_security_headers))
        .layer(security::build_cors_layer())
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
pub fn build_test_router(token: Option<&str>, store: ServerStore) -> Router {
    let state = AppState::new_for_test(token.map(str::to_string), store);
    Router::new()
        .route("/health", get(health))
        .route("/api/process/proxy", post(offload_process))
        .route("/api/asr/transcribe", post(asr::transcribe_local_whisper))
        .route("/mcp", post(mcp::handle_mcp))
        .layer(middleware::from_fn(add_security_headers))
        .layer(security::build_cors_layer())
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
    async fn proxy_blocks_ipv4_mapped_ipv6() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let req = Request::builder()
            .method("POST")
            .uri("/api/process/proxy")
            .header("content-type", "application/json")
            .header("authorization", "Bearer tok")
            .body(Body::from(
                json!({
                    "endpoint": "https://[::ffff:169.254.169.254]/latest/meta-data/",
                    "body": {}
                })
                .to_string(),
            ))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn auth_rejects_raw_token_without_bearer_scheme() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let req = Request::builder()
            .method("POST")
            .uri("/api/asr/transcribe")
            .header("content-type", "application/json")
            .header("authorization", "tok")
            .body(Body::from(json!({ "audio_base64": "" }).to_string()))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn security_headers_are_present() {
        let app = build_test_router(None, ServerStore::default());
        let req = Request::builder()
            .method("GET")
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(resp.headers().get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
        assert_eq!(
            resp.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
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
