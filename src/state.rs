use crate::config::ServerConfig;
#[cfg(test)]
use crate::config::{
    DEFAULT_ASR_MAX_CONCURRENCY, DEFAULT_AUTH_MAX_FAILURES_PER_MIN, DEFAULT_PROXY_MAX_CONCURRENCY,
    DEFAULT_WHISPER_URL,
};
use crate::models::SseMessage;
#[cfg(test)]
use crate::models::DEFAULT_PRESENCE_TTL_SECS;
use crate::{security, store, update};
use axum::async_trait;
use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Semaphore};

const SSE_CHANNEL_CAPACITY: usize = 256;
const AUTH_LIMITER_WINDOW: Duration = Duration::from_secs(60);
const AUTH_RETRY_AFTER_SECS: u64 = 60;
const AUTH_LIMITER_PRUNE_THRESHOLD: usize = 1024;

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub body: Value,
    pub retry_after: Option<u64>,
}

impl ApiError {
    pub fn new(status: StatusCode, error: impl Into<String>) -> Self {
        Self {
            status,
            body: json!({ "error": error.into() }),
            retry_after: None,
        }
    }

    pub fn json(status: StatusCode, body: Value) -> Self {
        Self {
            status,
            body,
            retry_after: None,
        }
    }

    pub fn too_many_requests(error: impl Into<String>, retry_after_secs: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            body: json!({ "error": error.into() }),
            retry_after: Some(retry_after_secs),
        }
    }

    pub fn internal(error: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut resp = (self.status, Json(self.body)).into_response();
        if let Some(secs) = self.retry_after {
            if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                resp.headers_mut().insert(header::RETRY_AFTER, val);
            }
        }
        resp
    }
}

/// Extracts socket peer IP from `ConnectInfo<SocketAddr>` if present; falls back to `"unknown"` in unit tests.
#[derive(Debug, Clone)]
pub struct PeerIp(pub String);

#[async_trait]
impl<S> FromRequestParts<S> for PeerIp
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip().to_string())
            .unwrap_or_else(|| "unknown".to_string());
        Ok(PeerIp(ip))
    }
}

pub struct AuthRateLimiter {
    max_failures: usize,
    window: Duration,
    buckets: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl AuthRateLimiter {
    pub fn new(max_failures: usize, window: Duration) -> Self {
        Self {
            max_failures: max_failures.max(1),
            window,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    fn prune_queue(q: &mut VecDeque<Instant>, now: Instant, window: Duration) {
        while let Some(&front) = q.front() {
            if now.duration_since(front) >= window {
                q.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn is_limited(&self, ip: &str, now: Instant) -> bool {
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        let Some(q) = buckets.get_mut(ip) else {
            return false;
        };
        Self::prune_queue(q, now, self.window);
        if q.is_empty() {
            buckets.remove(ip);
            return false;
        }
        q.len() >= self.max_failures
    }

    pub fn record_failure(&self, ip: &str, now: Instant) -> bool {
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        if buckets.len() >= AUTH_LIMITER_PRUNE_THRESHOLD {
            let window = self.window;
            buckets.retain(|_, q| {
                Self::prune_queue(q, now, window);
                !q.is_empty()
            });
        }
        let q = buckets.entry(ip.to_string()).or_default();
        Self::prune_queue(q, now, self.window);
        q.push_back(now);
        q.len() >= self.max_failures
    }

    pub fn record_success(&self, ip: &str) {
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        buckets.remove(ip);
    }
}

pub struct AppState {
    pub(crate) db: store::SqliteStore,
    pub(crate) http_client: reqwest::Client,
    pub(crate) proxy_allow_hosts: Vec<String>,
    pub(crate) whisper_url: String,
    pub(crate) token: Option<String>,
    pub(crate) presence_ttl_secs: i64,
    pub(crate) sse_tx: broadcast::Sender<SseMessage>,
    pub(crate) asr_semaphore: Arc<Semaphore>,
    pub(crate) proxy_semaphore: Arc<Semaphore>,
    pub(crate) auth_limiter: AuthRateLimiter,
    pub(crate) started_at: Instant,
    pub(crate) update: update::UpdateService,
}

pub fn build_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("failed to build shared reqwest client")
}

impl AppState {
    pub fn from_config(db: store::SqliteStore, cfg: &ServerConfig) -> Arc<Self> {
        let (sse_tx, _) = broadcast::channel(SSE_CHANNEL_CAPACITY);
        Arc::new(Self {
            db,
            http_client: build_http_client(),
            proxy_allow_hosts: cfg.proxy_allow_hosts.clone(),
            whisper_url: cfg.whisper_url.clone(),
            token: cfg.token.clone(),
            presence_ttl_secs: cfg.presence_ttl_secs,
            sse_tx,
            asr_semaphore: Arc::new(Semaphore::new(cfg.asr_max_concurrency)),
            proxy_semaphore: Arc::new(Semaphore::new(cfg.proxy_max_concurrency)),
            auth_limiter: AuthRateLimiter::new(cfg.auth_max_failures_per_min, AUTH_LIMITER_WINDOW),
            started_at: Instant::now(),
            update: update::UpdateService::from_config(
                cfg.update_check_enabled,
                cfg.update_repo.clone(),
                cfg.github_token.clone(),
            ),
        })
    }

    pub fn publish_sse(&self, msg: SseMessage) {
        let _ = self.sse_tx.send(msg);
    }

    pub fn check_auth(&self, headers: &HeaderMap, peer_ip: &str) -> Result<(), ApiError> {
        let Some(expected) = &self.token else {
            return Ok(());
        };
        let now = Instant::now();
        if self.auth_limiter.is_limited(peer_ip, now) {
            tracing::warn!(
                target: "audit",
                peer_ip = %peer_ip,
                status = 429,
                "authentication rate limit exceeded"
            );
            return Err(ApiError::too_many_requests(
                "Too many failed authentication attempts; retry later",
                AUTH_RETRY_AFTER_SECS,
            ));
        }

        let auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let provided = extract_bearer_token(auth).unwrap_or("");
        if !provided.is_empty() && security::constant_time_eq(provided, expected) {
            self.auth_limiter.record_success(peer_ip);
            Ok(())
        } else {
            let limited = self.auth_limiter.record_failure(peer_ip, now);
            tracing::warn!(
                target: "audit",
                peer_ip = %peer_ip,
                status = 401,
                rate_limited = limited,
                "authentication failed"
            );
            Err(ApiError::new(
                StatusCode::UNAUTHORIZED,
                "Unauthorized: invalid or missing Bearer token",
            ))
        }
    }

    pub(crate) fn mutate_active_note<F>(
        &self,
        note_id: &str,
        reason: &str,
        force_allow_clear: bool,
        mutator: F,
    ) -> Result<Option<store::NoteMutationOutcome>, store::NoteMutateError>
    where
        F: FnOnce(
            &crate::models::RemoteNote,
            String,
        ) -> Result<crate::models::RemoteNote, store::NoteMutateError>,
    {
        let outcome = self
            .db
            .mutate_active_note(note_id, reason, force_allow_clear, mutator)?;
        if let Some(store::NoteMutationOutcome::Accepted(ref stored)) = outcome {
            self.publish_sse(SseMessage::change_from_note(stored));
        }
        Ok(outcome)
    }

    #[cfg(test)]
    pub fn new_for_test(token: Option<String>, store: crate::models::ServerStore) -> Arc<Self> {
        Self::new_for_test_with_limits(
            token,
            store,
            DEFAULT_ASR_MAX_CONCURRENCY,
            DEFAULT_PROXY_MAX_CONCURRENCY,
            DEFAULT_AUTH_MAX_FAILURES_PER_MIN,
            update::UpdateService::from_env(),
        )
    }

    #[cfg(test)]
    pub fn new_for_test_with_limits(
        token: Option<String>,
        store: crate::models::ServerStore,
        asr_max_concurrency: usize,
        proxy_max_concurrency: usize,
        auth_max_failures_per_min: usize,
        update: update::UpdateService,
    ) -> Arc<Self> {
        let db = store::SqliteStore::open_in_memory().expect("in-memory sqlite");
        let all_notes: Vec<crate::models::RemoteNote> = store.notes.values().cloned().collect();
        let all_chats: Vec<crate::models::RemoteChatRecord> =
            store.chats.values().cloned().collect();
        db.seed_notes_for_test(&all_notes).expect("seed notes");
        db.seed_chats_for_test(&all_chats).expect("seed chats");
        for p in store.presences.values() {
            let _ = db.upsert_presence(p);
        }
        let (sse_tx, _) = broadcast::channel(SSE_CHANNEL_CAPACITY);
        Arc::new(Self {
            db,
            http_client: build_http_client(),
            proxy_allow_hosts: security::load_allow_hosts_from_env(),
            whisper_url: DEFAULT_WHISPER_URL.to_string(),
            token,
            presence_ttl_secs: DEFAULT_PRESENCE_TTL_SECS,
            sse_tx,
            asr_semaphore: Arc::new(Semaphore::new(asr_max_concurrency.max(1))),
            proxy_semaphore: Arc::new(Semaphore::new(proxy_max_concurrency.max(1))),
            auth_limiter: AuthRateLimiter::new(auth_max_failures_per_min, AUTH_LIMITER_WINDOW),
            started_at: Instant::now(),
            update,
        })
    }
}

fn extract_bearer_token(header_val: &str) -> Option<&str> {
    let trimmed = header_val.trim();
    let (scheme, token) = trimmed.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        let tok = token.trim();
        if !tok.is_empty() {
            return Some(tok);
        }
    }
    None
}
