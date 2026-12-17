mod asr;
mod config;
mod mcp;
mod models;
mod routes;
mod security;
mod state;
mod store;
mod update;

use chrono::Utc;
use models::{AUTO_BACKUP_INTERVAL_HOURS, AUTO_BACKUP_KEEP};
use routes::{build_cors_layer, build_router_with_cors};
use state::AppState;
use std::net::SocketAddr;

#[cfg(unix)]
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[cfg(windows)]
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let ctrl_break = async {
        match tokio::signal::windows::ctrl_break() {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    let ctrl_close = async {
        match tokio::signal::windows::ctrl_close() {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    let ctrl_shutdown = async {
        match tokio::signal::windows::ctrl_shutdown() {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = ctrl_c => {}
        _ = ctrl_break => {}
        _ = ctrl_close => {}
        _ = ctrl_shutdown => {}
    }
}

#[cfg(not(any(unix, windows)))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() {
    let data_dir = config::default_data_dir();
    let cfg = match config::load_config(&data_dir) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("ERROR: {e}");
            std::process::exit(1);
        }
    };
    config::init_tracing(cfg.log_dir.as_deref(), &cfg.log_level);

    let legacy_json = data_dir.join("notelet-server-store.json");
    let db_path = data_dir.join("notelet-server.db");
    let db = store::SqliteStore::open(&db_path).expect("failed to open SQLite store");
    if let Err(e) = db.quick_check() {
        tracing::error!(path = %db_path.display(), error = %e, "SQLite integrity check failed");
        std::process::exit(1);
    }
    match db.migrate_from_json_if_needed(&legacy_json) {
        Ok(true) => {
            tracing::info!(path = %db_path.display(), "migrated legacy JSON store to SQLite")
        }
        Ok(false) => {}
        Err(e) => tracing::warn!(error = %e, "legacy JSON migration skipped"),
    }
    let backup_dir = data_dir.join("backups");
    match db.backup_if_due(&backup_dir, AUTO_BACKUP_KEEP, AUTO_BACKUP_INTERVAL_HOURS) {
        Ok(Some(path)) => tracing::info!(path = %path.display(), "created automatic SQLite backup"),
        Ok(None) => {}
        Err(e) => tracing::warn!(error = %e, "automatic SQLite backup failed"),
    }
    if let Err(e) = db.purge_expired_presences(cfg.presence_ttl_secs, Utc::now()) {
        tracing::warn!(error = %e, "failed to purge expired presences on startup");
    }

    if cfg.token.is_none() {
        tracing::warn!(
            "NOTELET_SERVER_TOKEN is not set; API and MCP endpoints are unauthenticated (recommend binding NOTELET_SERVER_BIND=127.0.0.1 or setting a token)."
        );
    }
    let addr: SocketAddr = format!("{}:{}", cfg.bind, cfg.port)
        .parse()
        .expect("Invalid bind address");

    let state = AppState::from_config(db, &cfg);
    let state_for_shutdown = state.clone();
    let cors = build_cors_layer(cfg.cors_origins.as_deref(), true);
    let app = build_router_with_cors(state, cors);

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        addr = %addr,
        db_path = %db_path.display(),
        presence_ttl_secs = cfg.presence_ttl_secs,
        asr_max_concurrency = cfg.asr_max_concurrency,
        proxy_max_concurrency = cfg.proxy_max_concurrency,
        auth_max_failures_per_min = cfg.auth_max_failures_per_min,
        "Notelet-Server listening"
    );

    if let Ok(listener) = tokio::net::TcpListener::bind(addr).await {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server failed");
        match state_for_shutdown.db.wal_checkpoint_truncate() {
            Ok(()) => tracing::info!("SQLite WAL checkpoint (TRUNCATE) completed."),
            Err(e) => tracing::warn!(error = %e, "SQLite WAL checkpoint failed on shutdown"),
        }
    } else {
        tracing::error!(addr = %addr, "failed to bind listener");
        std::process::exit(1);
    }
}

#[cfg(test)]
pub fn build_test_router_with_state(state: std::sync::Arc<AppState>) -> axum::Router {
    routes::build_router(state)
}

#[cfg(test)]
pub fn build_test_router(token: Option<&str>, store: models::ServerStore) -> axum::Router {
    let state = AppState::new_for_test(token.map(str::to_string), store);
    build_test_router_with_state(state)
}

#[cfg(test)]
pub fn test_store_with_notes() -> models::ServerStore {
    use models::{RemoteNote, ServerStore};
    use serde_json::json;
    use std::collections::BTreeMap;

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
            version: 1,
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
            version: 1,
        },
    );
    ServerStore {
        notes,
        ..ServerStore::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, HeaderMap, Request, StatusCode};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use chrono::Duration as ChronoDuration;
    use http_body_util::BodyExt;
    use models::{format_utc_millis, RemoteNote, ServerStore, SseMessage};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};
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
    async fn proxy_blocks_ssrf_to_metadata_ip() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let (st, _) = json_request(
            &app,
            "POST",
            "/api/process/proxy",
            Some("tok"),
            Some(json!({
                "endpoint": "http://169.254.169.254/latest/meta-data/",
                "body": {}
            })),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn proxy_semaphore_returns_429_with_retry_after() {
        let state = AppState::new_for_test_with_limits(
            Some("tok".to_string()),
            ServerStore::default(),
            2,
            1,
            10,
            update::UpdateService::from_env(),
        );
        let _held = state.proxy_semaphore.clone().try_acquire_owned().unwrap();
        let app = build_test_router_with_state(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/process/proxy")
            .header("content-type", "application/json")
            .header("authorization", "Bearer tok")
            .body(Body::from(
                json!({ "endpoint": "https://api.openai.com/v1/models", "body": {} }).to_string(),
            ))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            resp.headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("5")
        );
    }

    #[tokio::test]
    async fn asr_transcribe_requires_auth_and_validates_empty_audio() {
        let app = build_test_router(Some("tok"), ServerStore::default());
        let (st, _) = json_request(
            &app,
            "POST",
            "/api/asr/transcribe",
            None,
            Some(json!({ "audio_base64": "" })),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        let (st, _) = json_request(
            &app,
            "POST",
            "/api/asr/transcribe",
            Some("tok"),
            Some(json!({ "audio_base64": "" })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn health_reports_v040_detail_status_and_503_on_db_error() {
        let state = AppState::new_for_test(Some("tok".to_string()), test_store_with_notes());
        let app = build_test_router_with_state(state.clone());

        let (status, body) = json_request(&app, "GET", "/health", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ok"], true);
        assert_eq!(body["service"], "notelet-server");
        assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
        assert!(body.get("entity_counts").is_none());

        let (status, detail) = json_request(&app, "GET", "/health?detail=1", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["db_ok"], true);
        assert_eq!(detail["latest_seq"], 2);
        assert_eq!(detail["entity_counts"]["note"], 1);
        assert!(detail.get("uptime_secs").is_some());
        assert!(detail.get("sse_subscribers").is_some());

        let (st_unauth, _) = json_request(&app, "GET", "/api/status", None, None).await;
        assert_eq!(st_unauth, StatusCode::UNAUTHORIZED);
        let (st_auth, status_body) =
            json_request(&app, "GET", "/api/status", Some("tok"), None).await;
        assert_eq!(st_auth, StatusCode::OK);
        assert_eq!(status_body["db_ok"], true);
        assert_eq!(status_body["entity_counts"]["note"], 1);

        // Simulate missing table causing detail health query failure (and ping still passes vs closed)
        state.db.exec_sql_for_test("DROP TABLE notes;").unwrap();
        let (st_err, _) = json_request(&app, "GET", "/health?detail=1", None, None).await;
        assert_eq!(st_err, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn auth_rate_limiter_returns_429_and_resets_on_success() {
        let state = AppState::new_for_test_with_limits(
            Some("tok".to_string()),
            ServerStore::default(),
            2,
            8,
            3,
            update::UpdateService::from_env(),
        );
        let app = build_test_router_with_state(state.clone());

        // 2 failures -> 401, then success resets
        for _ in 0..2 {
            let (st, _) = json_request(&app, "GET", "/api/v2/handshake", Some("wrong"), None).await;
            assert_eq!(st, StatusCode::UNAUTHORIZED);
        }
        let (st_ok, _) = json_request(&app, "GET", "/api/v2/handshake", Some("tok"), None).await;
        assert_eq!(st_ok, StatusCode::OK);

        // 3 consecutive failures -> 401, then 4th is 429 + Retry-After: 60
        for _ in 0..3 {
            let (st, _) = json_request(&app, "GET", "/api/v2/handshake", Some("wrong"), None).await;
            assert_eq!(st, StatusCode::UNAUTHORIZED);
        }
        let req = Request::builder()
            .method("GET")
            .uri("/api/v2/handshake")
            .header("authorization", "Bearer tok")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            resp.headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("60")
        );

        // Raw token without Bearer prefix is rejected
        let raw_state = AppState::new_for_test(Some("tok".to_string()), ServerStore::default());
        let raw_app = build_test_router_with_state(raw_state);
        let raw_req = Request::builder()
            .method("GET")
            .uri("/api/v2/handshake")
            .header("authorization", "tok")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            raw_app.oneshot(raw_req).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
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
        assert_eq!(
            res["conflicts"][0]["note"]["payload"]["segments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let snap = state.db.load_snapshot().unwrap();
        assert_eq!(store::segment_count(&snap.notes["note-a"].payload), 1);
        assert_eq!(state.db.list_revisions("note-a").unwrap().len(), 0);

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
        assert!(snap.notes["note-a"]
            .payload
            .get("allow_clear_segments")
            .is_none());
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
        assert_eq!(
            res["conflicts"][0]["note"]["payload"]["title"],
            "ミーティング"
        );
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["note-a"].sync_seq,
            initial_seq
        );

        let existing_payload = state.db.load_snapshot().unwrap().notes["note-a"]
            .payload
            .clone();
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
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["note-a"].sync_seq,
            initial_seq
        );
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
        let mut sse_rx = state.sse_tx.subscribe();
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
        assert!(matches!(
            sse_rx.try_recv().unwrap(),
            SseMessage::Change { deleted: true, .. }
        ));

        let (status, _) =
            json_request(&app, "GET", "/api/notes/note-a/revisions", None, None).await;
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
        assert!(matches!(
            sse_rx.try_recv().unwrap(),
            SseMessage::Change { deleted: false, .. }
        ));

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
                version: 1,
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
                version: 1,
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
                version: 1,
            },
        );
        let app = build_test_router(Some("tok"), store);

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
                version: 1,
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
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["subms-1"].sync_seq,
            initial_seq
        );
        assert_eq!(state.db.list_revisions("subms-1").unwrap().len(), 0);
    }

    #[tokio::test]
    async fn get_note_checks_auth_and_existence() {
        let app = routes::build_router(AppState::new_for_test(
            Some("tok".to_string()),
            test_store_with_notes(),
        ));

        let (st, _) = json_request(&app, "GET", "/api/notes/note-a", None, None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        let (st, body) = json_request(&app, "GET", "/api/notes/note-a", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body["note"]["id"], "note-a");

        let (st, body) = json_request(&app, "GET", "/api/notes/missing", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body["note"], Value::Null);
    }

    #[tokio::test]
    async fn sync_chats_merges_with_compare_timestamps_paginates_and_shares_seq() {
        let state = AppState::new_for_test(Some("tok".to_string()), ServerStore::default());
        let app = routes::build_router(state.clone());

        let (st, _) = json_request(
            &app,
            "POST",
            "/api/sync/chats",
            None,
            Some(json!({ "chats": [] })),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        let (st, res) = json_request(
            &app,
            "POST",
            "/api/sync/chats",
            Some("tok"),
            Some(json!({
                "chats": [
                    {
                        "id": "c1",
                        "kind": "main",
                        "updated_at": "2026-01-01T09:00:01+09:00",
                        "deleted": false,
                        "payload": { "v": "newer-jst" }
                    },
                    {
                        "id": "c1",
                        "kind": "main",
                        "updated_at": "2026-01-01T00:00:00.500Z",
                        "deleted": false,
                        "payload": { "v": "older-utc" }
                    },
                    {
                        "id": "c2",
                        "kind": "popup",
                        "updated_at": "2026-01-01T00:00:02.000Z",
                        "deleted": false,
                        "payload": { "v": "2" }
                    },
                    {
                        "id": "c3",
                        "kind": "main",
                        "updated_at": "2026-01-01T00:00:03.000Z",
                        "deleted": true,
                        "payload": { "v": "deleted" }
                    }
                ],
                "limit": 2
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res["has_more"], true);
        let page1 = res["chats"].as_array().unwrap();
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0]["id"], "c1");
        assert_eq!(page1[0]["payload"]["v"], "newer-jst");
        assert_eq!(page1[1]["id"], "c2");
        let cursor = res["cursor"].as_str().unwrap().to_string();
        assert_eq!(state.db.max_sync_seq().unwrap(), 3);

        let (st, res2) = json_request(
            &app,
            "POST",
            "/api/sync/chats",
            Some("tok"),
            Some(json!({ "chats": [], "cursor": cursor, "limit": 2 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res2["has_more"], false);
        assert_eq!(res2["chats"].as_array().unwrap().len(), 1);
        assert_eq!(res2["chats"][0]["id"], "c3");
        assert_eq!(res2["chats"][0]["deleted"], true);
        let cursor2 = res2["cursor"].as_str().unwrap().to_string();

        let (st, res3) = json_request(
            &app,
            "POST",
            "/api/sync/chats",
            Some("tok"),
            Some(json!({ "chats": [], "cursor": cursor2 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(res3["chats"], json!([]));
        assert_eq!(res3["cursor"], cursor2);
        assert_eq!(res3["has_more"], false);

        let (st, _) = json_request(
            &app,
            "POST",
            "/api/sync/chats",
            Some("tok"),
            Some(json!({
                "chats": [{
                    "id": "c1",
                    "kind": "main",
                    "updated_at": "2025-12-31T00:00:00Z",
                    "deleted": false,
                    "payload": { "v": "stale" }
                }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            state.db.load_snapshot().unwrap().chats["c1"].payload["v"],
            "newer-jst"
        );

        state.db.exec_sql_for_test("DROP TABLE chats;").unwrap();
        let (st, _) = json_request(
            &app,
            "POST",
            "/api/sync/chats",
            Some("tok"),
            Some(json!({
                "chats": [{
                    "id": "c4",
                    "kind": "main",
                    "updated_at": "2026-02-01T00:00:00Z",
                    "deleted": false,
                    "payload": { "v": "should-not-stick" }
                }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn presence_enforces_auth_conflict_force_ttl_sse_and_db_errors() {
        let state = AppState::new_for_test(Some("tok".to_string()), ServerStore::default());
        let mut sse_rx = state.sse_tx.subscribe();
        let app = routes::build_router(state.clone());

        let (st, _) = json_request(&app, "GET", "/api/presence", None, None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        let fresh = format_utc_millis(Utc::now());
        let stale = format_utc_millis(Utc::now() - ChronoDuration::seconds(180));

        let (st, _) = json_request(
            &app,
            "POST",
            "/api/presence",
            Some("tok"),
            Some(json!({
                "note_id": "n-active",
                "device_id": "d1",
                "device_name": "Phone",
                "heartbeat_at": fresh
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(matches!(
            sse_rx.try_recv().unwrap(),
            SseMessage::Presence { action, .. } if action == "upsert"
        ));

        // Conflict when another device holds active presence and force=false
        let (st, conflict_body) = json_request(
            &app,
            "POST",
            "/api/presence",
            Some("tok"),
            Some(json!({
                "note_id": "n-active",
                "device_id": "d2",
                "device_name": "PC",
                "heartbeat_at": fresh
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(conflict_body["active_presence"]["device_id"], "d1");

        // Force handover succeeds and emits SSE upsert
        let (st, _) = json_request(
            &app,
            "POST",
            "/api/presence",
            Some("tok"),
            Some(json!({
                "note_id": "n-active",
                "device_id": "d2",
                "device_name": "PC",
                "heartbeat_at": fresh,
                "force": true
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(matches!(
            sse_rx.try_recv().unwrap(),
            SseMessage::Presence { action, device_id, .. } if action == "upsert" && device_id == "d2"
        ));

        // Insert stale presence
        let (st, _) = json_request(
            &app,
            "POST",
            "/api/presence",
            Some("tok"),
            Some(json!({
                "note_id": "n-stale",
                "device_id": "d3",
                "device_name": "OldPC",
                "heartbeat_at": stale
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let _ = sse_rx.try_recv();

        let (st, res) = json_request(&app, "GET", "/api/presence", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        let list = res["presences"].as_array().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["note_id"], "n-active");
        assert!(!state
            .db
            .load_snapshot()
            .unwrap()
            .presences
            .contains_key("n-stale"));

        // Wrong device_id does not delete active presence
        let (st, _) = json_request(
            &app,
            "DELETE",
            "/api/presence?note_id=n-active&device_id=other",
            Some("tok"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(state
            .db
            .load_snapshot()
            .unwrap()
            .presences
            .contains_key("n-active"));

        // Owner delete emits SSE delete
        let (st, _) = json_request(
            &app,
            "DELETE",
            "/api/presence?note_id=n-active&device_id=d2",
            Some("tok"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(matches!(
            sse_rx.try_recv().unwrap(),
            SseMessage::Presence { action, note_id, .. } if action == "delete" && note_id == "n-active"
        ));

        state.db.exec_sql_for_test("DROP TABLE presences;").unwrap();
        let (st, _) = json_request(
            &app,
            "POST",
            "/api/presence",
            Some("tok"),
            Some(json!({
                "note_id": "n-fail",
                "device_id": "d3",
                "device_name": "Fail",
                "heartbeat_at": format_utc_millis(Utc::now())
            })),
        )
        .await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);

        let (st, _) = json_request(
            &app,
            "DELETE",
            "/api/presence?note_id=n-active&device_id=d2",
            Some("tok"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn v2_handshake_unified_sync_conflicts_idempotency_skew_and_devices() {
        let state = AppState::new_for_test(Some("tok".to_string()), test_store_with_notes());
        let app = build_test_router_with_state(state.clone());

        let (st, _) = json_request(&app, "GET", "/api/v2/handshake", None, None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);

        let (st, hs) = json_request(&app, "GET", "/api/v2/handshake", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hs["protocol_version"], 2);
        assert_eq!(hs["server_version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(hs["auth_required"], true);
        assert_eq!(hs["entity_counts"]["note"], 1);
        assert_eq!(hs["entity_counts"]["folder"], 0);
        let features = hs["features"].as_array().unwrap();
        assert!(features.iter().any(|f| f == "sse"));
        assert!(features.iter().any(|f| f == "presence_conflict"));

        // Push all 5 unified entity types with skewed client clock (-10 min)
        let skewed_ts = format_utc_millis(Utc::now() - ChronoDuration::minutes(10));
        let (st, sync1) = json_request(
            &app,
            "POST",
            "/api/v2/sync",
            Some("tok"),
            Some(json!({
                "device_id": "android-1",
                "device_name": "Notelet Android",
                "platform": "android",
                "app_version": "0.36.0",
                "since_seq": 0,
                "limit": 200,
                "changes": [
                    {
                        "entity_type": "note",
                        "id": "n-v2",
                        "base_version": 0,
                        "idempotency_key": "idem-note-1",
                        "deleted": false,
                        "updated_at": skewed_ts,
                        "payload": { "id": "n-v2", "title": "V2 Note", "segments": [{ "text": "alpha" }] }
                    },
                    {
                        "entity_type": "chat",
                        "id": "c-v2",
                        "base_version": 0,
                        "deleted": false,
                        "updated_at": skewed_ts,
                        "payload": { "kind": "main", "messages": [{ "text": "hi" }] }
                    },
                    {
                        "entity_type": "folder",
                        "id": "f-v2",
                        "base_version": 0,
                        "deleted": false,
                        "updated_at": skewed_ts,
                        "payload": { "name": "University" }
                    },
                    {
                        "entity_type": "recipe",
                        "id": "r-v2",
                        "base_version": 0,
                        "deleted": false,
                        "updated_at": skewed_ts,
                        "payload": { "name": "Lecture Summary" }
                    },
                    {
                        "entity_type": "dictionary",
                        "id": "d-v2",
                        "base_version": 0,
                        "deleted": false,
                        "updated_at": skewed_ts,
                        "payload": { "term": "国際関係論" }
                    }
                ]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(sync1["accepted"].as_array().unwrap().len(), 5);
        assert_eq!(sync1["conflicts"], json!([]));
        assert_eq!(sync1["failed"], json!([]));
        let seq_after_create = sync1["latest_seq"].as_i64().unwrap();
        assert_eq!(sync1["next_seq"], seq_after_create);

        // Even with -10 min skewed clock, pulling from seq_after_create - 5 returns items strictly by server_seq!
        let (st, pull_skew) = json_request(
            &app,
            "POST",
            "/api/v2/sync",
            Some("tok"),
            Some(json!({
                "device_id": "pc-1",
                "device_name": "Notelet Windows",
                "platform": "windows",
                "app_version": "0.36.0",
                "since_seq": seq_after_create - 2,
                "limit": 1,
                "changes": []
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(pull_skew["has_more"], true);
        assert_eq!(pull_skew["changes"].as_array().unwrap().len(), 1);
        assert_eq!(pull_skew["changes"][0]["id"], "r-v2");
        assert_eq!(pull_skew["next_seq"], seq_after_create - 1);

        // Idempotency key replay returns exact prior accepted without bumping version/seq
        let (st, replay) = json_request(
            &app,
            "POST",
            "/api/v2/sync",
            Some("tok"),
            Some(json!({
                "device_id": "android-1",
                "since_seq": seq_after_create,
                "changes": [{
                    "entity_type": "note",
                    "id": "n-v2",
                    "base_version": 0,
                    "idempotency_key": "idem-note-1",
                    "deleted": false,
                    "updated_at": skewed_ts,
                    "payload": { "id": "n-v2", "title": "SHOULD NOT APPLY", "segments": [] }
                }]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(replay["accepted"][0]["version"], 1);
        assert_eq!(replay["latest_seq"], seq_after_create);

        // Optimistic lock mismatch vs idempotent identical content
        let (st, mismatch) = json_request(
            &app,
            "POST",
            "/api/v2/sync",
            Some("tok"),
            Some(json!({
                "device_id": "pc-1",
                "since_seq": seq_after_create,
                "changes": [
                    {
                        "entity_type": "note",
                        "id": "n-v2",
                        "base_version": 99,
                        "deleted": false,
                        "updated_at": format_utc_millis(Utc::now()),
                        "payload": { "id": "n-v2", "title": "Conflict", "segments": [{ "text": "beta" }] }
                    },
                    {
                        "entity_type": "note",
                        "id": "n-v2",
                        "base_version": 99,
                        "deleted": false,
                        "updated_at": format_utc_millis(Utc::now()),
                        "payload": { "id": "n-v2", "title": "V2 Note", "segments": [{ "text": "alpha" }] }
                    },
                    {
                        "entity_type": "note",
                        "id": "n-v2",
                        "base_version": 1,
                        "deleted": false,
                        "updated_at": format_utc_millis(Utc::now()),
                        "payload": { "id": "n-v2", "title": "Clear attempt", "segments": [] }
                    }
                ]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(mismatch["accepted"].as_array().unwrap().len(), 1);
        assert_eq!(mismatch["accepted"][0]["version"], 1);
        let conflicts = mismatch["conflicts"].as_array().unwrap();
        assert_eq!(conflicts.len(), 2);
        assert_eq!(conflicts[0]["reason"], "version_mismatch");
        assert_eq!(conflicts[0]["server_version"], 1);
        assert_eq!(conflicts[1]["reason"], "empty_segments_overwrite");

        // Devices list includes android-1 and pc-1
        let (st, dev_res) = json_request(&app, "GET", "/api/v2/devices", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        let devices = dev_res["devices"].as_array().unwrap();
        assert_eq!(devices.len(), 2);

        // Handshake counts reflect all unified entities
        let (_, hs2) = json_request(&app, "GET", "/api/v2/handshake", Some("tok"), None).await;
        assert_eq!(hs2["entity_counts"]["note"], 2);
        assert_eq!(hs2["entity_counts"]["chat"], 1);
        assert_eq!(hs2["entity_counts"]["folder"], 1);
        assert_eq!(hs2["entity_counts"]["recipe"], 1);
        assert_eq!(hs2["entity_counts"]["dictionary"], 1);
    }

    #[tokio::test]
    async fn v2_events_sse_requires_bearer_header_and_streams_connected_change_and_presence() {
        let state = AppState::new_for_test(Some("tok".to_string()), test_store_with_notes());
        let app = build_test_router_with_state(state.clone());

        // URL query token must NOT authenticate SSE
        let query_req = Request::builder()
            .method("GET")
            .uri("/api/v2/events?token=tok")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(query_req).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::new();
        let mut resp = client
            .get(format!("http://{addr}/api/v2/events"))
            .header("authorization", "Bearer tok")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert!(resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .contains("text/event-stream"));

        // Publish one change and one presence event after connecting
        let first_chunk = tokio::time::timeout(std::time::Duration::from_secs(3), resp.chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let first_text = String::from_utf8_lossy(&first_chunk);
        assert!(first_text.contains("event: connected"));
        assert!(first_text.contains(concat!(
            "\"server_version\":\"",
            env!("CARGO_PKG_VERSION"),
            "\""
        )));

        state.publish_sse(SseMessage::Change {
            latest_seq: 42,
            entity_type: "note".to_string(),
            entity_id: "n-sse".to_string(),
            version: 2,
            deleted: false,
        });
        state.publish_sse(SseMessage::Presence {
            action: "upsert".to_string(),
            note_id: "n-sse".to_string(),
            device_id: "d1".to_string(),
            device_name: "Phone".to_string(),
            heartbeat_at: format_utc_millis(Utc::now()),
        });

        let mut collected = String::new();
        for _ in 0..4 {
            if collected.contains("event: change") && collected.contains("event: presence") {
                break;
            }
            let chunk = tokio::time::timeout(std::time::Duration::from_secs(3), resp.chunk())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            collected.push_str(&String::from_utf8_lossy(&chunk));
        }
        assert!(collected.contains("event: change"));
        assert!(collected.contains("\"entity_id\":\"n-sse\""));
        assert!(collected.contains("event: presence"));
        assert!(collected.contains("\"action\":\"upsert\""));
    }

    #[tokio::test]
    async fn update_check_enforces_auth_disabled_mode_and_sends_user_agent() {
        let disabled_state = AppState::new_for_test_with_limits(
            Some("tok".to_string()),
            ServerStore::default(),
            2,
            8,
            10,
            update::UpdateService::new_for_test(
                "http://127.0.0.1:1".to_string(),
                "example/repo".to_string(),
                false,
            ),
        );
        let app = routes::build_router(disabled_state);
        let (st, _) = json_request(&app, "GET", "/api/update/check", None, None).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        let (st, body) = json_request(&app, "GET", "/api/update/check", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body["update_available"], false);
        assert_eq!(body["error"], "update check disabled");

        let captured_ua = Arc::new(Mutex::new(String::new()));
        let ua_clone = captured_ua.clone();
        let mock_app = Router::new().route(
            "/repos/example/repo/releases/latest",
            get(move |headers: HeaderMap| {
                let ua_clone = ua_clone.clone();
                async move {
                    let ua = headers
                        .get("user-agent")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    *ua_clone.lock().unwrap() = ua;
                    Json(json!({
                        "tag_name": "v0.5.0-rc.1",
                        "html_url": "https://github.com/example/repo/releases/tag/v0.5.0-rc.1",
                        "assets": [{
                            "name": "Notelet-Server_windows_x64.exe",
                            "browser_download_url": "https://github.com/example/repo/releases/download/v0.5.0-rc.1/Notelet-Server_windows_x64.exe"
                        }]
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, mock_app).await;
        });

        let mock_state = AppState::new_for_test_with_limits(
            Some("tok".to_string()),
            ServerStore::default(),
            2,
            8,
            10,
            update::UpdateService::new_for_test(
                format!("http://127.0.0.1:{port}"),
                "example/repo".to_string(),
                true,
            ),
        );
        let app2 = routes::build_router(mock_state);
        let (st, body) = json_request(&app2, "GET", "/api/update/check", Some("tok"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body["current_version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(body["latest_version"], "0.5.0-rc.1");
        assert_eq!(body["update_available"], true);
        assert_eq!(
            *captured_ua.lock().unwrap(),
            concat!("Notelet-Server/", env!("CARGO_PKG_VERSION"))
        );
    }

    #[tokio::test]
    async fn proxy_does_not_follow_redirects_and_preserves_non_json_error_body() {
        let mock_app = Router::new()
            .route(
                "/redirect",
                post(|| async {
                    (
                        StatusCode::FOUND,
                        [(header::LOCATION, "http://169.254.169.254/latest/meta-data/")],
                        "redirecting",
                    )
                }),
            )
            .route(
                "/plain-error",
                post(|| async { (StatusCode::BAD_REQUEST, "upstream plain failure") }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, mock_app).await;
        });

        let app = routes::build_router(AppState::new_for_test(
            Some("tok".to_string()),
            ServerStore::default(),
        ));

        let (st, body) = json_request(
            &app,
            "POST",
            "/api/process/proxy",
            Some("tok"),
            Some(json!({
                "endpoint": format!("http://127.0.0.1:{port}/redirect"),
                "body": {}
            })),
        )
        .await;
        assert_eq!(st, StatusCode::FOUND);
        assert_eq!(body["error"], "redirecting");

        let (st, body) = json_request(
            &app,
            "POST",
            "/api/process/proxy",
            Some("tok"),
            Some(json!({
                "endpoint": format!("http://127.0.0.1:{port}/plain-error"),
                "body": {}
            })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "upstream plain failure");
    }

    #[tokio::test]
    async fn cors_layer_restricts_configured_origins() {
        let cors = build_cors_layer(
            Some("https://allowed.example, http://localhost:1420"),
            false,
        );
        let app =
            build_router_with_cors(AppState::new_for_test(None, ServerStore::default()), cors);

        let allowed_req = Request::builder()
            .method("GET")
            .uri("/health")
            .header("origin", "https://allowed.example")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(allowed_req).await.unwrap();
        assert_eq!(
            resp.headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("https://allowed.example")
        );

        let denied_req = Request::builder()
            .method("GET")
            .uri("/health")
            .header("origin", "https://evil.example")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(denied_req).await.unwrap();
        assert!(resp.headers().get("access-control-allow-origin").is_none());
    }
}
