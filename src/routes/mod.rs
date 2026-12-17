pub mod presence;
pub mod proxy;
pub mod sync;
pub mod v2;

use crate::models::MAX_BODY_LIMIT_BYTES;
use crate::state::{ApiError, AppState, PeerIp};
use crate::{asr, mcp, update};
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::header::{self, HeaderName};
use axum::http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;

#[derive(Debug, Default, Deserialize)]
pub struct HealthQuery {
    #[serde(default)]
    detail: Option<String>,
}

fn build_status_payload(state: &AppState) -> Result<Value, ApiError> {
    state.db.ping().map_err(|e| {
        tracing::error!(error = %e, "SQLite health check failed");
        ApiError::json(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "ok": false, "error": e }),
        )
    })?;
    let latest_seq = state.db.max_sync_seq().map_err(ApiError::internal)?;
    let entity_counts = state.db.entity_counts().map_err(ApiError::internal)?;
    let active_presences = state
        .db
        .active_presence_count(state.presence_ttl_secs, Utc::now())
        .map_err(ApiError::internal)?;
    Ok(json!({
        "ok": true,
        "service": "notelet-server",
        "version": env!("CARGO_PKG_VERSION"),
        "db_ok": true,
        "latest_seq": latest_seq,
        "uptime_secs": state.started_at.elapsed().as_secs(),
        "entity_counts": entity_counts,
        "active_presences": active_presences,
        "sse_subscribers": state.sse_tx.receiver_count(),
    }))
}

pub async fn health(
    State(state): State<Arc<AppState>>,
    Query(q): Query<HealthQuery>,
) -> Result<Json<Value>, ApiError> {
    let want_detail = q
        .detail
        .as_deref()
        .map(|s| s.trim() == "1" || s.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if want_detail {
        return Ok(Json(build_status_payload(&state)?));
    }
    state.db.ping().map_err(|e| {
        tracing::error!(error = %e, "SQLite health check failed");
        ApiError::json(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "ok": false, "error": e }),
        )
    })?;
    Ok(Json(json!({
        "ok": true,
        "service": "notelet-server",
        "version": env!("CARGO_PKG_VERSION"),
    })))
}

pub async fn status(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    Ok(Json(build_status_payload(&state)?))
}

pub fn build_cors_layer(raw_origins: Option<&str>, warn: bool) -> CorsLayer {
    let mut origins: Vec<HeaderValue> = Vec::new();
    if let Some(raw) = raw_origins {
        for part in raw.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            match HeaderValue::from_str(trimmed) {
                Ok(val) => origins.push(val),
                Err(e) if warn => {
                    tracing::warn!(
                        origin = trimmed,
                        error = %e,
                        "ignoring invalid CORS origin entry"
                    );
                }
                Err(_) => {}
            }
        }
    }
    if origins.is_empty() {
        if warn {
            tracing::warn!(
                "NOTELET_SERVER_CORS_ORIGINS is not set; using permissive CORS for backward compatibility."
            );
        }
        CorsLayer::permissive()
    } else {
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(origins))
            .allow_methods([Method::GET, Method::POST, Method::DELETE, Method::OPTIONS])
            .allow_headers([
                header::AUTHORIZATION,
                header::CONTENT_TYPE,
                HeaderName::from_static("idempotency-key"),
                HeaderName::from_static("last-event-id"),
            ])
    }
}

pub fn build_router_with_cors(state: Arc<AppState>, cors: CorsLayer) -> Router {
    let trace_layer = TraceLayer::new_for_http()
        .make_span_with(|req: &Request<_>| {
            tracing::info_span!(
                "http",
                method = %req.method(),
                path = %req.uri().path()
            )
        })
        .on_response(
            |res: &Response<_>, latency: Duration, _span: &tracing::Span| {
                let code = res.status().as_u16();
                let latency_ms = latency.as_millis() as u64;
                if res.status().is_server_error() {
                    tracing::warn!(target: "audit", status = code, latency_ms, "http 5xx response");
                } else if matches!(code, 401 | 403 | 429) {
                    tracing::warn!(target: "audit", status = code, latency_ms, "http restricted response");
                } else {
                    tracing::info!(status = code, latency_ms, "http request");
                }
            },
        );

    Router::new()
        .route("/health", get(health))
        .route("/api/status", get(status))
        .route("/api/sync/notes", post(sync::sync_notes))
        .route("/api/sync/manifest", get(sync::sync_manifest))
        .route("/api/notes/:id", get(sync::get_note))
        .route("/api/notes/:id/revisions", get(sync::list_note_revisions))
        .route(
            "/api/notes/:id/revisions/:rev_id/restore",
            post(sync::restore_note_revision),
        )
        .route("/api/sync/chats", post(sync::sync_chats))
        .route("/api/v2/handshake", get(v2::handshake))
        .route("/api/v2/sync", post(v2::sync))
        .route("/api/v2/events", get(v2::events))
        .route("/api/v2/devices", get(v2::list_devices))
        .route(
            "/api/presence",
            get(presence::list_presence)
                .post(presence::upsert_presence)
                .delete(presence::delete_presence),
        )
        .route("/api/process/proxy", post(proxy::offload_process))
        .route("/api/asr/transcribe", post(asr::transcribe_local_whisper))
        .route("/api/update/check", get(update::update_check))
        .route("/mcp", post(mcp::handle_mcp))
        .layer(DefaultBodyLimit::max(MAX_BODY_LIMIT_BYTES))
        .layer(trace_layer)
        .layer(cors)
        .with_state(state)
}

#[cfg(test)]
pub fn build_router(state: Arc<AppState>) -> Router {
    let raw_origins = std::env::var("NOTELET_SERVER_CORS_ORIGINS").ok();
    let cors = build_cors_layer(raw_origins.as_deref(), false);
    build_router_with_cors(state, cors)
}
