use crate::models::{format_utc_millis, V2HandshakeResponse, V2SyncRequest, V2SyncResponse};
use crate::state::{ApiError, AppState, PeerIp};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::Json;
use chrono::Utc;
use serde_json::{json, Value};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::{Stream, StreamExt};

const SSE_KEEP_ALIVE_SECS: u64 = 25;

pub async fn handshake(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Json<V2HandshakeResponse>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let latest_seq = state.db.max_sync_seq().map_err(ApiError::internal)?;
    let entity_counts = state.db.entity_counts().map_err(ApiError::internal)?;
    Ok(Json(V2HandshakeResponse {
        protocol_version: 2,
        server_version: env!("CARGO_PKG_VERSION").to_string(),
        server_time: format_utc_millis(Utc::now()),
        latest_seq,
        auth_required: state.token.is_some(),
        features: vec![
            "sync_v2",
            "sse",
            "optimistic_lock",
            "idempotency",
            "fts5",
            "unified_entities",
            "revisions",
            "manifest",
            "presence_conflict",
        ],
        entity_counts,
    }))
}

pub async fn sync(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
    Json(req): Json<V2SyncRequest>,
) -> Result<Json<V2SyncResponse>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let output = state.db.apply_v2_sync(&req).map_err(ApiError::internal)?;
    for event in output.sse_events {
        state.publish_sse(event);
    }
    Ok(Json(output.response))
}

pub async fn events(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let latest_seq = state.db.max_sync_seq().map_err(ApiError::internal)?;
    let rx = state.sse_tx.subscribe();

    let connected = Event::default().event("connected").data(
        json!({
            "latest_seq": latest_seq,
            "server_version": env!("CARGO_PKG_VERSION"),
        })
        .to_string(),
    );
    let initial = tokio_stream::once(Ok::<Event, Infallible>(connected));
    let updates = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(msg) => {
            let ev = Event::default()
                .event(msg.event_name())
                .data(msg.to_json_string());
            Some(Ok::<Event, Infallible>(ev))
        }
        Err(BroadcastStreamRecvError::Lagged(skipped)) => {
            tracing::warn!(skipped, "SSE subscriber lagged behind broadcast buffer");
            None
        }
    });

    Ok(Sse::new(initial.chain(updates)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(SSE_KEEP_ALIVE_SECS))
            .text("keep-alive"),
    ))
}

pub async fn list_devices(
    State(state): State<Arc<AppState>>,
    PeerIp(peer_ip): PeerIp,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    state.check_auth(&headers, &peer_ip)?;
    let devices = state.db.list_devices().map_err(ApiError::internal)?;
    Ok(Json(json!({ "devices": devices })))
}
