use crate::models::{
    compare_timestamps, format_utc_millis, normalize_utc, parse_rfc3339_utc,
    strip_html_to_plain_text, DeviceInfo, EntityCounts, EntityType, PresenceInfo, RemoteChatRecord,
    RemoteNote, ServerStore, SseMessage, V2AcceptedItem, V2ChangeInput, V2ChangeItem,
    V2ConflictItem, V2FailedItem, V2SyncRequest, V2SyncResponse,
};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::cmp::Ordering;
#[cfg(test)]
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration as StdDuration, SystemTime};

const AUTO_BACKUP_PREFIX: &str = "notelet-server-auto-";
const AUTO_BACKUP_SUFFIX: &str = ".db";

const SYNC_META_LAST_SEQ_KEY: &str = "last_sync_seq";
const MAX_REVISIONS_PER_NOTE: usize = 20;
const DELETE_REVISION_RETENTION_DAYS: i64 = 30;
const IDEMPOTENCY_TTL_HOURS: i64 = 24;
const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

#[derive(Debug, Clone, Serialize)]
pub struct NoteConflict {
    pub id: String,
    pub reason: String,
    pub note: RemoteNote,
}

#[derive(Debug, Clone, Serialize)]
pub struct NoteFailure {
    pub id: String,
    pub error: String,
}

#[derive(Debug, Clone)]
pub enum NoteMutationOutcome {
    Accepted(RemoteNote),
    Conflict(NoteConflict),
}

#[derive(Debug, Clone)]
pub enum NoteMutateError {
    InvalidPayload(String),
    Internal(String),
}

#[derive(Debug, Default)]
pub struct SyncBatchResult {
    pub accepted: Vec<String>,
    pub conflicts: Vec<NoteConflict>,
    pub failed: Vec<NoteFailure>,
    pub mutated: Vec<RemoteNote>,
}

#[derive(Debug, Default)]
pub struct V2SyncBatchOutput {
    pub response: V2SyncResponse,
    pub sse_events: Vec<SseMessage>,
}

impl Default for V2SyncResponse {
    fn default() -> Self {
        Self {
            protocol_version: 2,
            server_time: format_utc_millis(Utc::now()),
            latest_seq: 0,
            next_seq: 0,
            has_more: false,
            accepted: Vec::new(),
            conflicts: Vec::new(),
            failed: Vec::new(),
            changes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "item", rename_all = "snake_case")]
enum CachedSyncOutcome {
    Accepted(V2AcceptedItem),
    Conflict(V2ConflictItem),
    Failed(V2FailedItem),
}

#[derive(Debug, Clone, Serialize)]
pub struct ManifestItem {
    pub id: String,
    pub updated_at: String,
    pub deleted: bool,
    pub sync_seq: i64,
    pub seg_cnt: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ManifestResponse {
    pub max_sync_seq: i64,
    pub items: Vec<ManifestItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NoteRevisionMeta {
    pub rev_id: i64,
    pub sync_seq: i64,
    pub updated_at: String,
    pub deleted: bool,
    pub device_id: String,
    pub reason: String,
    pub replaced_at: String,
    pub seg_cnt: usize,
    pub title: String,
}

#[derive(Debug, Clone)]
struct NoteRevisionRecord {
    note_id: String,
    device_id: String,
    payload: Value,
}

#[derive(Debug, Clone)]
struct EntityRecord {
    entity_type: EntityType,
    id: String,
    version: i64,
    server_seq: i64,
    deleted: bool,
    updated_at: String,
    updated_by_device_id: String,
    payload: Value,
}

#[derive(Debug, Clone, Copy)]
struct ChangeLogEntry<'a> {
    server_seq: i64,
    entity_type: EntityType,
    entity_id: &'a str,
    version: i64,
    deleted: bool,
    updated_at: &'a str,
    device_id: &'a str,
}

pub(crate) fn segment_count(payload: &Value) -> usize {
    payload
        .get("segments")
        .and_then(|v| v.as_array())
        .map(|a| a.len())
        .unwrap_or(0)
}

pub(crate) fn next_timestamp_after(existing_ts: Option<&str>) -> String {
    let now = Utc::now();
    let base_ms = now.timestamp_millis();
    let candidate_ms = match existing_ts.and_then(parse_rfc3339_utc) {
        Some(existing_dt) => base_ms.max(existing_dt.timestamp_millis().saturating_add(1)),
        None => base_ms,
    };
    DateTime::<Utc>::from_timestamp_millis(candidate_ms)
        .map(format_utc_millis)
        .unwrap_or_else(|| format_utc_millis(now))
}

fn parse_payload_or_warn(table: &str, id: &str, raw: &str) -> Value {
    match serde_json::from_str::<Value>(raw) {
        Ok(value) => value,
        Err(e) => {
            tracing::warn!(table, id, error = %e, "corrupted JSON payload in SQLite row");
            Value::Null
        }
    }
}

fn is_auto_backup_name(name: &str) -> bool {
    name.starts_with(AUTO_BACKUP_PREFIX) && name.ends_with(AUTO_BACKUP_SUFFIX)
}

fn extract_and_strip_allow_clear(mut payload: Value) -> (Value, bool) {
    let allow_clear = payload
        .get("allow_clear_segments")
        .and_then(|v| v.as_bool())
        == Some(true);
    if let Some(obj) = payload.as_object_mut() {
        obj.remove("allow_clear_segments");
    }
    (payload, allow_clear)
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string()
}

fn extract_fts_fields(payload: &Value) -> (String, String, String, String, String) {
    let title = str_field(payload, "title");
    let summary = str_field(payload, "summary");
    let manual_notes = strip_html_to_plain_text(&str_field(payload, "manual_notes"));
    let mut transcript_parts = Vec::new();
    if let Some(segs) = payload.get("segments").and_then(|v| v.as_array()) {
        for seg in segs {
            if let Some(text) = seg.get("text").and_then(|v| v.as_str()) {
                if !text.is_empty() {
                    transcript_parts.push(text.to_string());
                }
            }
        }
    }
    for key in ["decisions", "participants"] {
        if let Some(arr) = payload.get(key).and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(s) = item.as_str() {
                    if !s.is_empty() {
                        transcript_parts.push(s.to_string());
                    }
                }
            }
        }
    }
    if let Some(items) = payload.get("action_items").and_then(|v| v.as_array()) {
        for item in items {
            let text = item.get("text").and_then(|v| v.as_str()).unwrap_or("");
            let assignee = item.get("assignee").and_then(|v| v.as_str()).unwrap_or("");
            if !text.is_empty() || !assignee.is_empty() {
                transcript_parts.push(format!("{text} {assignee}").trim().to_string());
            }
        }
    }
    let transcript = transcript_parts.join("\n");
    let tags = payload
        .get("tags")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default();
    (title, summary, manual_notes, transcript, tags)
}

pub(crate) fn note_payload_matches_query(payload: &Value, q_lower: &str) -> bool {
    if q_lower.is_empty() {
        return true;
    }
    let mut haystack = String::new();
    haystack.push_str(&str_field(payload, "title"));
    haystack.push('\n');
    haystack.push_str(&str_field(payload, "summary"));
    haystack.push('\n');
    haystack.push_str(&strip_html_to_plain_text(&str_field(
        payload,
        "manual_notes",
    )));
    for tag in payload
        .get("tags")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
    {
        if let Some(s) = tag.as_str() {
            haystack.push('\n');
            haystack.push_str(s);
        }
    }
    for d in payload
        .get("decisions")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
    {
        if let Some(s) = d.as_str() {
            haystack.push('\n');
            haystack.push_str(s);
        }
    }
    if let Some(items) = payload.get("action_items").and_then(|v| v.as_array()) {
        for item in items {
            let text = item.get("text").and_then(|v| v.as_str()).unwrap_or("");
            let assignee = item.get("assignee").and_then(|v| v.as_str()).unwrap_or("");
            haystack.push('\n');
            haystack.push_str(text);
            haystack.push(' ');
            haystack.push_str(assignee);
        }
    }
    for p in payload
        .get("participants")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
    {
        if let Some(s) = p.as_str() {
            haystack.push('\n');
            haystack.push_str(s);
        }
    }
    if let Some(segs) = payload.get("segments").and_then(|v| v.as_array()) {
        for seg in segs {
            if let Some(text) = seg.get("text").and_then(|v| v.as_str()) {
                haystack.push('\n');
                haystack.push_str(text);
            }
        }
    }
    haystack.to_lowercase().contains(q_lower)
}

fn contains_non_ascii(s: &str) -> bool {
    !s.is_ascii()
}

fn build_fts_query(raw: &str) -> Option<String> {
    if raw.trim().is_empty() || contains_non_ascii(raw) {
        return None;
    }
    let mut terms = Vec::new();
    for part in raw.split_whitespace() {
        let cleaned: String = part.chars().filter(|c| *c != '"' && *c != '\0').collect();
        if cleaned.is_empty() {
            continue;
        }
        if !cleaned.chars().any(|c| c.is_ascii_alphanumeric()) {
            return None;
        }
        terms.push(format!("\"{cleaned}\""));
    }
    if terms.is_empty() {
        None
    } else {
        Some(terms.join(" "))
    }
}

fn escape_sql_like(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn sort_key(payload: &Value, updated_at: &str) -> String {
    let created = str_field(payload, "created_at");
    if !created.is_empty() {
        created
    } else {
        updated_at.to_string()
    }
}

fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool, String> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(|e| format!("{table}テーブル情報取得失敗: {e}"))?;
    let cols = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|e| format!("{table}カラム確認失敗: {e}"))?;
    for col in cols {
        if col.map_err(|e| format!("{table}カラム読込失敗: {e}"))? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn idempotency_cutoff_iso(now: DateTime<Utc>) -> String {
    format_utc_millis(now - Duration::hours(IDEMPOTENCY_TTL_HOURS))
}

fn validate_idempotency_key(raw: Option<&str>) -> Result<Option<String>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_IDEMPOTENCY_KEY_LEN {
        return Err(format!(
            "Idempotency key must be at most {MAX_IDEMPOTENCY_KEY_LEN} characters"
        ));
    }
    Ok(Some(trimmed.to_string()))
}

pub struct SqliteStore {
    conn: Mutex<Connection>,
}

impl SqliteStore {
    pub fn open(db_path: &Path) -> Result<Self, String> {
        if let Some(parent) = db_path.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("DBディレクトリ作成失敗: {e}"))?;
        }
        let conn = Connection::open(db_path).map_err(|e| format!("SQLiteオープン失敗: {e}"))?;
        Self::init_conn(conn)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(|e| format!("SQLiteメモリDB失敗: {e}"))?;
        Self::init_conn(conn)
    }

    fn init_conn(mut conn: Connection) -> Result<Self, String> {
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS notes (
                 id TEXT PRIMARY KEY,
                 updated_at TEXT NOT NULL,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 device_id TEXT NOT NULL DEFAULT '',
                 payload TEXT NOT NULL,
                 sync_seq INTEGER NOT NULL DEFAULT 0,
                 version INTEGER NOT NULL DEFAULT 1
             );
             CREATE TABLE IF NOT EXISTS sync_meta (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS note_revisions (
                 rev_id INTEGER PRIMARY KEY AUTOINCREMENT,
                 note_id TEXT NOT NULL,
                 sync_seq INTEGER NOT NULL,
                 updated_at TEXT NOT NULL,
                 deleted INTEGER NOT NULL,
                 device_id TEXT NOT NULL,
                 reason TEXT NOT NULL,
                 replaced_at TEXT NOT NULL,
                 payload TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_note_revisions_note_id
                 ON note_revisions(note_id, rev_id DESC);
             CREATE TABLE IF NOT EXISTS chats (
                 id TEXT PRIMARY KEY,
                 kind TEXT NOT NULL,
                 updated_at TEXT NOT NULL,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 payload TEXT NOT NULL,
                 version INTEGER NOT NULL DEFAULT 1,
                 server_seq INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS presences (
                 note_id TEXT PRIMARY KEY,
                 device_id TEXT NOT NULL,
                 device_name TEXT NOT NULL,
                 heartbeat_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS entities (
                 entity_type TEXT NOT NULL,
                 id TEXT NOT NULL,
                 version INTEGER NOT NULL DEFAULT 1,
                 server_seq INTEGER NOT NULL,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 updated_at TEXT NOT NULL,
                 updated_by_device_id TEXT NOT NULL DEFAULT '',
                 payload TEXT NOT NULL,
                 PRIMARY KEY (entity_type, id)
             );
             CREATE TABLE IF NOT EXISTS change_log (
                 server_seq INTEGER PRIMARY KEY,
                 entity_type TEXT NOT NULL,
                 entity_id TEXT NOT NULL,
                 version INTEGER NOT NULL,
                 deleted INTEGER NOT NULL,
                 updated_at TEXT NOT NULL,
                 device_id TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS idempotency_keys (
                 key TEXT PRIMARY KEY,
                 device_id TEXT NOT NULL,
                 response_json TEXT NOT NULL,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS devices (
                 device_id TEXT PRIMARY KEY,
                 device_name TEXT NOT NULL DEFAULT '',
                 platform TEXT NOT NULL DEFAULT '',
                 app_version TEXT NOT NULL DEFAULT '',
                 last_seen_at TEXT NOT NULL,
                 last_seq INTEGER NOT NULL DEFAULT 0
             );
             CREATE VIRTUAL TABLE IF NOT EXISTS notes_fts USING fts5(
                 id UNINDEXED,
                 title,
                 summary,
                 manual_notes,
                 transcript,
                 tags,
                 tokenize='unicode61'
             );",
        )
        .map_err(|e| format!("SQLiteスキーマ初期化失敗: {e}"))?;

        if !has_column(&conn, "notes", "sync_seq")? {
            conn.execute(
                "ALTER TABLE notes ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .map_err(|e| format!("notes.sync_seqカラム追加失敗: {e}"))?;
        }
        if !has_column(&conn, "notes", "version")? {
            conn.execute(
                "ALTER TABLE notes ADD COLUMN version INTEGER NOT NULL DEFAULT 1",
                [],
            )
            .map_err(|e| format!("notes.versionカラム追加失敗: {e}"))?;
        }
        if !has_column(&conn, "chats", "version")? {
            conn.execute(
                "ALTER TABLE chats ADD COLUMN version INTEGER NOT NULL DEFAULT 1",
                [],
            )
            .map_err(|e| format!("chats.versionカラム追加失敗: {e}"))?;
        }
        if !has_column(&conn, "chats", "server_seq")? {
            conn.execute(
                "ALTER TABLE chats ADD COLUMN server_seq INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .map_err(|e| format!("chats.server_seqカラム追加失敗: {e}"))?;
        }

        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_notes_sync_seq ON notes(sync_seq);
             CREATE INDEX IF NOT EXISTS idx_notes_deleted_updated_id ON notes(deleted, updated_at, id);
             CREATE INDEX IF NOT EXISTS idx_chats_server_seq ON chats(server_seq);
             CREATE INDEX IF NOT EXISTS idx_chats_deleted_updated_id ON chats(deleted, updated_at, id);
             CREATE INDEX IF NOT EXISTS idx_entities_server_seq ON entities(server_seq);
             CREATE INDEX IF NOT EXISTS idx_change_log_entity ON change_log(entity_type, entity_id);",
        )
        .map_err(|e| format!("インデックス作成失敗: {e}"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("バックフィルTX開始失敗: {e}"))?;
        Self::backfill_v2_in_tx(&tx)?;
        tx.commit()
            .map_err(|e| format!("バックフィルTXコミット失敗: {e}"))?;

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn read_last_sync_seq_in_tx(tx: &Transaction<'_>) -> Result<i64, String> {
        let meta_val: Option<String> = tx
            .query_row(
                "SELECT value FROM sync_meta WHERE key = ?1",
                params![SYNC_META_LAST_SEQ_KEY],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("last_sync_seq取得失敗: {e}"))?;
        let meta_seq = meta_val
            .and_then(|s| s.trim().parse::<i64>().ok())
            .unwrap_or(0);
        let max_note_seq: i64 = tx
            .query_row("SELECT COALESCE(MAX(sync_seq), 0) FROM notes", [], |r| {
                r.get(0)
            })
            .map_err(|e| format!("MAX(notes.sync_seq)取得失敗: {e}"))?;
        let max_chat_seq: i64 = tx
            .query_row("SELECT COALESCE(MAX(server_seq), 0) FROM chats", [], |r| {
                r.get(0)
            })
            .map_err(|e| format!("MAX(chats.server_seq)取得失敗: {e}"))?;
        let max_entity_seq: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(server_seq), 0) FROM entities",
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("MAX(entities.server_seq)取得失敗: {e}"))?;
        let max_log_seq: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(server_seq), 0) FROM change_log",
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("MAX(change_log.server_seq)取得失敗: {e}"))?;
        Ok(meta_seq
            .max(max_note_seq)
            .max(max_chat_seq)
            .max(max_entity_seq)
            .max(max_log_seq))
    }

    fn write_last_sync_seq_in_tx(tx: &Transaction<'_>, seq: i64) -> Result<(), String> {
        tx.execute(
            "INSERT OR REPLACE INTO sync_meta (key, value) VALUES (?1, ?2)",
            params![SYNC_META_LAST_SEQ_KEY, seq.to_string()],
        )
        .map_err(|e| format!("last_sync_seq保存失敗: {e}"))?;
        Ok(())
    }

    fn append_change_log_in_tx(
        tx: &Transaction<'_>,
        entry: ChangeLogEntry<'_>,
    ) -> Result<(), String> {
        tx.execute(
            "INSERT OR REPLACE INTO change_log
             (server_seq, entity_type, entity_id, version, deleted, updated_at, device_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                entry.server_seq,
                entry.entity_type.as_str(),
                entry.entity_id,
                entry.version.max(1),
                i32::from(entry.deleted),
                entry.updated_at,
                entry.device_id
            ],
        )
        .map_err(|e| format!("change_log保存失敗: {e}"))?;
        Ok(())
    }

    fn sync_note_fts_in_tx(tx: &Transaction<'_>, note: &RemoteNote) -> Result<(), String> {
        tx.execute("DELETE FROM notes_fts WHERE id = ?1", params![note.id])
            .map_err(|e| format!("notes_fts削除失敗: {e}"))?;
        if note.deleted {
            return Ok(());
        }
        let (title, summary, manual_notes, transcript, tags) = extract_fts_fields(&note.payload);
        tx.execute(
            "INSERT INTO notes_fts (id, title, summary, manual_notes, transcript, tags)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![note.id, title, summary, manual_notes, transcript, tags],
        )
        .map_err(|e| format!("notes_fts更新失敗: {e}"))?;
        Ok(())
    }

    fn backfill_v2_in_tx(tx: &Transaction<'_>) -> Result<(), String> {
        let mut next_seq = Self::read_last_sync_seq_in_tx(tx)?;

        // 1. Backfill notes.sync_seq = 0
        let mut pending_notes: Vec<(String, String)> = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT id, updated_at FROM notes WHERE sync_seq = 0")
                .map_err(|e| format!("notes sync_seq=0取得失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("notes sync_seq=0読込失敗: {e}"))?;
            for row in rows {
                pending_notes.push(row.map_err(|e| format!("notes sync_seq=0パース失敗: {e}"))?);
            }
        }
        if !pending_notes.is_empty() {
            pending_notes
                .sort_by(|a, b| compare_timestamps(&a.1, &b.1).then_with(|| a.0.cmp(&b.0)));
            for (id, _) in pending_notes {
                next_seq += 1;
                tx.execute(
                    "UPDATE notes SET sync_seq = ?1 WHERE id = ?2",
                    params![next_seq, id],
                )
                .map_err(|e| format!("notes.sync_seqバックフィル失敗: {e}"))?;
            }
        }

        // 2. Backfill chats.server_seq = 0
        let mut pending_chats: Vec<(String, String)> = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT id, updated_at FROM chats WHERE server_seq = 0")
                .map_err(|e| format!("chats server_seq=0取得失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("chats server_seq=0読込失敗: {e}"))?;
            for row in rows {
                pending_chats.push(row.map_err(|e| format!("chats server_seq=0パース失敗: {e}"))?);
            }
        }
        if !pending_chats.is_empty() {
            pending_chats
                .sort_by(|a, b| compare_timestamps(&a.1, &b.1).then_with(|| a.0.cmp(&b.0)));
            for (id, _) in pending_chats {
                next_seq += 1;
                tx.execute(
                    "UPDATE chats SET server_seq = ?1 WHERE id = ?2",
                    params![next_seq, id],
                )
                .map_err(|e| format!("chats.server_seqバックフィル失敗: {e}"))?;
            }
        }

        Self::write_last_sync_seq_in_tx(tx, next_seq)?;

        // 3. Backfill change_log if empty
        let log_count: i64 = tx
            .query_row("SELECT COUNT(*) FROM change_log", [], |r| r.get(0))
            .map_err(|e| format!("change_log件数確認失敗: {e}"))?;
        if log_count == 0 {
            tx.execute_batch(
                "INSERT OR IGNORE INTO change_log (server_seq, entity_type, entity_id, version, deleted, updated_at, device_id)
                 SELECT sync_seq, 'note', id, CASE WHEN version > 0 THEN version ELSE 1 END, deleted, updated_at, device_id
                 FROM notes WHERE sync_seq > 0;
                 INSERT OR IGNORE INTO change_log (server_seq, entity_type, entity_id, version, deleted, updated_at, device_id)
                 SELECT server_seq, 'chat', id, CASE WHEN version > 0 THEN version ELSE 1 END, deleted, updated_at, ''
                 FROM chats WHERE server_seq > 0;
                 INSERT OR IGNORE INTO change_log (server_seq, entity_type, entity_id, version, deleted, updated_at, device_id)
                 SELECT server_seq, entity_type, id, CASE WHEN version > 0 THEN version ELSE 1 END, deleted, updated_at, updated_by_device_id
                 FROM entities WHERE server_seq > 0;",
            )
            .map_err(|e| format!("change_logバックフィル失敗: {e}"))?;
        }

        // 4. Backfill notes_fts if empty and active notes exist
        let fts_count: i64 = tx
            .query_row("SELECT COUNT(*) FROM notes_fts", [], |r| r.get(0))
            .map_err(|e| format!("notes_fts件数確認失敗: {e}"))?;
        if fts_count == 0 {
            let mut active_notes = Vec::new();
            {
                let mut stmt = tx
                    .prepare(
                        "SELECT id, updated_at, deleted, device_id, payload, sync_seq, version
                         FROM notes WHERE deleted = 0",
                    )
                    .map_err(|e| format!("notes_fts用ノート取得失敗: {e}"))?;
                let rows = stmt
                    .query_map([], Self::row_to_note)
                    .map_err(|e| format!("notes_fts用ノート読込失敗: {e}"))?;
                for row in rows {
                    active_notes
                        .push(row.map_err(|e| format!("notes_fts用ノートパース失敗: {e}"))?);
                }
            }
            for note in active_notes {
                Self::sync_note_fts_in_tx(tx, &note)?;
            }
        }

        Ok(())
    }

    fn row_to_note(row: &rusqlite::Row<'_>) -> rusqlite::Result<RemoteNote> {
        let row_id: String = row.get(0)?;
        let payload_str: String = row.get(4)?;
        let payload = parse_payload_or_warn("notes", &row_id, &payload_str);
        Ok(RemoteNote {
            id: row_id,
            updated_at: row.get(1)?,
            deleted: row.get::<_, i32>(2)? != 0,
            device_id: row.get(3)?,
            payload,
            sync_seq: row.get(5)?,
            version: row.get::<_, i64>(6)?.max(1),
        })
    }

    fn row_to_chat(row: &rusqlite::Row<'_>) -> rusqlite::Result<RemoteChatRecord> {
        let row_id: String = row.get(0)?;
        let payload_str: String = row.get(4)?;
        let payload = parse_payload_or_warn("chats", &row_id, &payload_str);
        Ok(RemoteChatRecord {
            id: row_id,
            kind: row.get(1)?,
            updated_at: row.get(2)?,
            deleted: row.get::<_, i32>(3)? != 0,
            payload,
            version: row.get::<_, i64>(5)?.max(1),
            server_seq: row.get(6)?,
        })
    }

    fn row_to_entity(row: &rusqlite::Row<'_>) -> rusqlite::Result<EntityRecord> {
        let raw_type: String = row.get(0)?;
        let id: String = row.get(1)?;
        let payload_str: String = row.get(7)?;
        let payload = parse_payload_or_warn("entities", &id, &payload_str);
        Ok(EntityRecord {
            entity_type: EntityType::from_db_str(&raw_type).unwrap_or(EntityType::Folder),
            id,
            version: row.get::<_, i64>(2)?.max(1),
            server_seq: row.get(3)?,
            deleted: row.get::<_, i32>(4)? != 0,
            updated_at: row.get(5)?,
            updated_by_device_id: row.get(6)?,
            payload,
        })
    }

    fn load_note_in_tx(tx: &Transaction<'_>, id: &str) -> Result<Option<RemoteNote>, String> {
        tx.query_row(
            "SELECT id, updated_at, deleted, device_id, payload, sync_seq, version
             FROM notes WHERE id = ?1",
            params![id],
            Self::row_to_note,
        )
        .optional()
        .map_err(|e| format!("ノート読込失敗: {e}"))
    }

    fn load_chat_in_tx(tx: &Transaction<'_>, id: &str) -> Result<Option<RemoteChatRecord>, String> {
        tx.query_row(
            "SELECT id, kind, updated_at, deleted, payload, version, server_seq
             FROM chats WHERE id = ?1",
            params![id],
            Self::row_to_chat,
        )
        .optional()
        .map_err(|e| format!("チャット読込失敗: {e}"))
    }

    fn load_entity_in_tx(
        tx: &Transaction<'_>,
        entity_type: EntityType,
        id: &str,
    ) -> Result<Option<EntityRecord>, String> {
        tx.query_row(
            "SELECT entity_type, id, version, server_seq, deleted, updated_at, updated_by_device_id, payload
             FROM entities WHERE entity_type = ?1 AND id = ?2",
            params![entity_type.as_str(), id],
            Self::row_to_entity,
        )
        .optional()
        .map_err(|e| format!("エンティティ読込失敗: {e}"))
    }

    fn archive_and_prune_revisions_in_tx(
        tx: &Transaction<'_>,
        existing: &RemoteNote,
        reason: &str,
        now_dt: DateTime<Utc>,
    ) -> Result<(), String> {
        let payload_str = serde_json::to_string(&existing.payload)
            .map_err(|e| format!("履歴payloadシリアライズ失敗: {e}"))?;
        let replaced_at = format_utc_millis(now_dt);
        tx.execute(
            "INSERT INTO note_revisions (note_id, sync_seq, updated_at, deleted, device_id, reason, replaced_at, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                existing.id,
                existing.sync_seq,
                existing.updated_at,
                i32::from(existing.deleted),
                existing.device_id,
                reason,
                replaced_at,
                payload_str
            ],
        )
        .map_err(|e| format!("履歴保存失敗: {e}"))?;

        let retention_cutoff = Duration::days(DELETE_REVISION_RETENTION_DAYS);
        let mut to_delete: Vec<i64> = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT rev_id, reason, replaced_at
                     FROM note_revisions
                     WHERE note_id = ?1
                     ORDER BY rev_id DESC",
                )
                .map_err(|e| format!("履歴整理クエリ失敗: {e}"))?;
            let rows = stmt
                .query_map(params![existing.id], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| format!("履歴整理読込失敗: {e}"))?;
            for (idx, row) in rows.enumerate() {
                let (rev_id, rev_reason, rev_replaced_at) =
                    row.map_err(|e| format!("履歴整理行パース失敗: {e}"))?;
                if idx < MAX_REVISIONS_PER_NOTE {
                    continue;
                }
                if rev_reason == "before_delete" {
                    if let Some(dt) = parse_rfc3339_utc(&rev_replaced_at) {
                        if now_dt.signed_duration_since(dt) < retention_cutoff {
                            continue;
                        }
                    }
                }
                to_delete.push(rev_id);
            }
        }

        for rev_id in to_delete {
            tx.execute(
                "DELETE FROM note_revisions WHERE rev_id = ?1",
                params![rev_id],
            )
            .map_err(|e| format!("古い履歴削除失敗: {e}"))?;
        }
        Ok(())
    }

    fn write_note_in_tx(
        tx: &Transaction<'_>,
        id: String,
        updated_at: String,
        deleted: bool,
        device_id: String,
        payload: Value,
        version: i64,
    ) -> Result<RemoteNote, String> {
        let next_seq = Self::read_last_sync_seq_in_tx(tx)? + 1;
        let payload_str =
            serde_json::to_string(&payload).map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
        tx.execute(
            "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload, sync_seq, version)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                id,
                updated_at,
                i32::from(deleted),
                device_id,
                payload_str,
                next_seq,
                version
            ],
        )
        .map_err(|e| format!("ノート保存失敗: {e}"))?;
        Self::write_last_sync_seq_in_tx(tx, next_seq)?;
        Self::append_change_log_in_tx(
            tx,
            ChangeLogEntry {
                server_seq: next_seq,
                entity_type: EntityType::Note,
                entity_id: &id,
                version,
                deleted,
                updated_at: &updated_at,
                device_id: &device_id,
            },
        )?;
        let stored = RemoteNote {
            id,
            updated_at,
            deleted,
            device_id,
            payload,
            sync_seq: next_seq,
            version,
        };
        Self::sync_note_fts_in_tx(tx, &stored)?;
        Ok(stored)
    }

    fn apply_note_mutation_in_tx(
        tx: &Transaction<'_>,
        incoming: RemoteNote,
        forced_reason: Option<&str>,
        force_allow_clear: bool,
    ) -> Result<(NoteMutationOutcome, bool), String> {
        let norm_incoming_ts = if incoming.updated_at.trim().is_empty() {
            format_utc_millis(Utc::now())
        } else {
            normalize_utc(&incoming.updated_at)
        };
        let (cleaned_payload, flag_allow_clear) = extract_and_strip_allow_clear(incoming.payload);
        let allow_clear = force_allow_clear || flag_allow_clear;
        let existing = Self::load_note_in_tx(tx, &incoming.id)?;
        let next_version = existing.as_ref().map(|n| n.version.max(1) + 1).unwrap_or(1);

        if let Some(existing) = existing {
            let cmp = compare_timestamps(&norm_incoming_ts, &existing.updated_at);
            match cmp {
                Ordering::Less => {
                    let raw_equal = compare_timestamps(&incoming.updated_at, &existing.updated_at)
                        == Ordering::Equal;
                    if raw_equal
                        && incoming.deleted == existing.deleted
                        && cleaned_payload == existing.payload
                    {
                        return Ok((NoteMutationOutcome::Accepted(existing), false));
                    }
                    return Ok((
                        NoteMutationOutcome::Conflict(NoteConflict {
                            id: incoming.id,
                            reason: "stale_timestamp".to_string(),
                            note: existing,
                        }),
                        false,
                    ));
                }
                Ordering::Equal => {
                    if incoming.deleted == existing.deleted && cleaned_payload == existing.payload {
                        return Ok((NoteMutationOutcome::Accepted(existing), false));
                    }
                    return Ok((
                        NoteMutationOutcome::Conflict(NoteConflict {
                            id: incoming.id,
                            reason: "stale_timestamp".to_string(),
                            note: existing,
                        }),
                        false,
                    ));
                }
                Ordering::Greater => {
                    if !incoming.deleted
                        && !existing.deleted
                        && segment_count(&existing.payload) > 0
                        && segment_count(&cleaned_payload) == 0
                        && !allow_clear
                    {
                        return Ok((
                            NoteMutationOutcome::Conflict(NoteConflict {
                                id: incoming.id,
                                reason: "empty_segments_overwrite".to_string(),
                                note: existing,
                            }),
                            false,
                        ));
                    }

                    let reason =
                        forced_reason.unwrap_or(if incoming.deleted && !existing.deleted {
                            "before_delete"
                        } else {
                            "before_update"
                        });
                    Self::archive_and_prune_revisions_in_tx(tx, &existing, reason, Utc::now())?;
                }
            }
        }

        let stored = Self::write_note_in_tx(
            tx,
            incoming.id,
            norm_incoming_ts,
            incoming.deleted,
            incoming.device_id,
            cleaned_payload,
            next_version,
        )?;
        Ok((NoteMutationOutcome::Accepted(stored), true))
    }

    pub fn ping(&self) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row("SELECT 1", [], |r| r.get::<_, i64>(0))
            .map_err(|e| format!("SQLite ping失敗: {e}"))?;
        Ok(())
    }

    pub fn apply_sync_notes(
        &self,
        incoming_notes: &[RemoteNote],
    ) -> Result<SyncBatchResult, String> {
        if incoming_notes.is_empty() {
            return Ok(SyncBatchResult::default());
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let mut result = SyncBatchResult::default();

        for incoming in incoming_notes {
            if incoming.id.trim().is_empty() {
                result.failed.push(NoteFailure {
                    id: incoming.id.clone(),
                    error: "ノートIDが空です".to_string(),
                });
                continue;
            }
            match Self::apply_note_mutation_in_tx(&tx, incoming.clone(), None, false)? {
                (NoteMutationOutcome::Accepted(stored), did_mutate) => {
                    result.accepted.push(stored.id.clone());
                    if did_mutate {
                        result.mutated.push(stored);
                    }
                }
                (NoteMutationOutcome::Conflict(conflict), _) => {
                    result.conflicts.push(conflict);
                }
            }
        }

        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(result)
    }

    pub fn query_v1_notes(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<RemoteNote>, i64, bool), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let max_sync_seq = Self::read_last_sync_seq_in_tx(&tx)?;
        let fetch_limit = (limit.saturating_add(1)) as i64;
        let trimmed = cursor.map(str::trim).filter(|c| !c.is_empty());

        let mut notes = match trimmed {
            Some(raw) if raw.starts_with("seq:") => {
                let last_seq = raw
                    .strip_prefix("seq:")
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .map(|n| n.max(0))
                    .unwrap_or(0);
                let mut stmt = tx
                    .prepare(
                        "SELECT id, updated_at, deleted, device_id, payload, sync_seq, version
                         FROM notes
                         WHERE sync_seq > ?1
                         ORDER BY sync_seq ASC, id ASC
                         LIMIT ?2",
                    )
                    .map_err(|e| format!("notes seqクエリ失敗: {e}"))?;
                let rows = stmt
                    .query_map(params![last_seq, fetch_limit], Self::row_to_note)
                    .map_err(|e| format!("notes seq読込失敗: {e}"))?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(|e| format!("notes行パース失敗: {e}"))?);
                }
                out
            }
            Some(raw) => {
                let mut meta = Vec::new();
                {
                    let mut stmt = tx
                        .prepare("SELECT id, updated_at, sync_seq FROM notes")
                        .map_err(|e| format!("notes cursorメタ取得失敗: {e}"))?;
                    let rows = stmt
                        .query_map([], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, i64>(2)?,
                            ))
                        })
                        .map_err(|e| format!("notes cursorメタ読込失敗: {e}"))?;
                    for row in rows {
                        meta.push(row.map_err(|e| format!("notes cursorメタパース失敗: {e}"))?);
                    }
                }
                let mut matched: Vec<(String, i64)> =
                    if let Some((ts, last_id)) = raw.split_once('|') {
                        meta.into_iter()
                            .filter(|(id, updated_at, _)| {
                                match compare_timestamps(updated_at, ts) {
                                    Ordering::Greater => true,
                                    Ordering::Equal => id.as_str() > last_id,
                                    Ordering::Less => false,
                                }
                            })
                            .map(|(id, _, seq)| (id, seq))
                            .collect()
                    } else {
                        meta.into_iter()
                            .filter(|(_, updated_at, _)| {
                                compare_timestamps(updated_at, raw) == Ordering::Greater
                            })
                            .map(|(id, _, seq)| (id, seq))
                            .collect()
                    };
                matched.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
                matched.truncate(limit.saturating_add(1));
                let mut out = Vec::with_capacity(matched.len());
                for (id, _) in matched {
                    if let Some(note) = Self::load_note_in_tx(&tx, &id)? {
                        out.push(note);
                    }
                }
                out
            }
            None => {
                let mut stmt = tx
                    .prepare(
                        "SELECT id, updated_at, deleted, device_id, payload, sync_seq, version
                         FROM notes
                         WHERE sync_seq > 0
                         ORDER BY sync_seq ASC, id ASC
                         LIMIT ?1",
                    )
                    .map_err(|e| format!("notes初期クエリ失敗: {e}"))?;
                let rows = stmt
                    .query_map(params![fetch_limit], Self::row_to_note)
                    .map_err(|e| format!("notes初期読込失敗: {e}"))?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(|e| format!("notes行パース失敗: {e}"))?);
                }
                out
            }
        };

        let has_more = notes.len() > limit;
        if has_more {
            notes.truncate(limit);
        }
        Ok((notes, max_sync_seq, has_more))
    }

    pub fn get_note(&self, id: &str) -> Result<Option<RemoteNote>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::load_note_in_tx(&tx, id)
    }

    pub fn get_active_note(&self, id: &str) -> Result<Option<RemoteNote>, String> {
        Ok(self.get_note(id)?.filter(|n| !n.deleted))
    }

    pub fn get_manifest(&self) -> Result<ManifestResponse, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let max_sync_seq = Self::read_last_sync_seq_in_tx(&tx)?;
        let mut stmt = tx
            .prepare(
                "SELECT id, updated_at, deleted, sync_seq,
                        CASE
                            WHEN json_valid(payload) AND json_type(payload, '$.segments') = 'array'
                            THEN json_array_length(payload, '$.segments')
                            ELSE 0
                        END
                 FROM notes
                 ORDER BY sync_seq ASC, id ASC",
            )
            .map_err(|e| format!("manifestクエリ失敗: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok(ManifestItem {
                    id: row.get(0)?,
                    updated_at: row.get(1)?,
                    deleted: row.get::<_, i32>(2)? != 0,
                    sync_seq: row.get(3)?,
                    seg_cnt: row.get::<_, i64>(4)?.max(0) as usize,
                })
            })
            .map_err(|e| format!("manifest読込失敗: {e}"))?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row.map_err(|e| format!("manifest行パース失敗: {e}"))?);
        }
        Ok(ManifestResponse {
            max_sync_seq,
            items,
        })
    }

    pub fn mutate_active_note<F>(
        &self,
        note_id: &str,
        reason: &str,
        force_allow_clear: bool,
        mutator: F,
    ) -> Result<Option<NoteMutationOutcome>, NoteMutateError>
    where
        F: FnOnce(&RemoteNote, String) -> Result<RemoteNote, NoteMutateError>,
    {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn
            .transaction()
            .map_err(|e| NoteMutateError::Internal(format!("TX開始失敗: {e}")))?;
        let Some(existing) = Self::load_note_in_tx(&tx, note_id)
            .map_err(NoteMutateError::Internal)?
            .filter(|n| !n.deleted)
        else {
            return Ok(None);
        };
        let next_ts = next_timestamp_after(Some(&existing.updated_at));
        let updated = mutator(&existing, next_ts)?;
        let (outcome, _) =
            Self::apply_note_mutation_in_tx(&tx, updated, Some(reason), force_allow_clear)
                .map_err(NoteMutateError::Internal)?;
        tx.commit()
            .map_err(|e| NoteMutateError::Internal(format!("TXコミット失敗: {e}")))?;
        Ok(Some(outcome))
    }

    pub fn list_revisions(&self, note_id: &str) -> Result<Vec<NoteRevisionMeta>, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT rev_id, sync_seq, updated_at, deleted, device_id, reason, replaced_at, payload
                 FROM note_revisions
                 WHERE note_id = ?1
                 ORDER BY rev_id DESC",
            )
            .map_err(|e| format!("履歴一覧クエリ失敗: {e}"))?;
        let rows = stmt
            .query_map(params![note_id], |row| {
                let rev_id: i64 = row.get(0)?;
                let payload_str: String = row.get(7)?;
                let payload =
                    parse_payload_or_warn("note_revisions", &rev_id.to_string(), &payload_str);
                let title = str_field(&payload, "title");
                Ok(NoteRevisionMeta {
                    rev_id,
                    sync_seq: row.get(1)?,
                    updated_at: row.get(2)?,
                    deleted: row.get::<_, i32>(3)? != 0,
                    device_id: row.get(4)?,
                    reason: row.get(5)?,
                    replaced_at: row.get(6)?,
                    seg_cnt: segment_count(&payload),
                    title,
                })
            })
            .map_err(|e| format!("履歴一覧読込失敗: {e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("履歴行パース失敗: {e}"))?);
        }
        Ok(out)
    }

    pub fn restore_revision(
        &self,
        note_id: &str,
        rev_id: i64,
    ) -> Result<Option<RemoteNote>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let rev: Option<NoteRevisionRecord> = tx
            .query_row(
                "SELECT note_id, device_id, payload
                 FROM note_revisions
                 WHERE note_id = ?1 AND rev_id = ?2",
                params![note_id, rev_id],
                |row| {
                    let row_note_id: String = row.get(0)?;
                    let payload_str: String = row.get(2)?;
                    let payload = parse_payload_or_warn(
                        "note_revisions",
                        &format!("{row_note_id}#{rev_id}"),
                        &payload_str,
                    );
                    Ok(NoteRevisionRecord {
                        note_id: row_note_id,
                        device_id: row.get(1)?,
                        payload,
                    })
                },
            )
            .optional()
            .map_err(|e| format!("復元対象履歴取得失敗: {e}"))?;
        let Some(rev) = rev else {
            return Ok(None);
        };

        let existing = Self::load_note_in_tx(&tx, note_id)?;
        let restored_ts = next_timestamp_after(existing.as_ref().map(|n| n.updated_at.as_str()));
        let mut restored_payload = rev.payload;
        if let Some(obj) = restored_payload.as_object_mut() {
            obj.insert("updated_at".to_string(), Value::String(restored_ts.clone()));
        }
        let device_id = existing
            .as_ref()
            .map(|n| n.device_id.clone())
            .unwrap_or(rev.device_id);
        let restored = RemoteNote {
            id: rev.note_id,
            updated_at: restored_ts,
            deleted: false,
            device_id,
            payload: restored_payload,
            sync_seq: 0,
            version: existing.as_ref().map(|n| n.version).unwrap_or(1),
        };
        let (outcome, _) =
            Self::apply_note_mutation_in_tx(&tx, restored, Some("before_restore"), true)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        match outcome {
            NoteMutationOutcome::Accepted(stored) => Ok(Some(stored)),
            NoteMutationOutcome::Conflict(conflict) => {
                Err(format!("復元時に競合が発生しました: {}", conflict.reason))
            }
        }
    }

    pub fn max_sync_seq(&self) -> Result<i64, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::read_last_sync_seq_in_tx(&tx)
    }

    fn write_chat_in_tx(
        tx: &Transaction<'_>,
        mut chat: RemoteChatRecord,
        device_id: &str,
    ) -> Result<RemoteChatRecord, String> {
        let next_seq = Self::read_last_sync_seq_in_tx(tx)? + 1;
        chat.server_seq = next_seq;
        let payload_str = serde_json::to_string(&chat.payload)
            .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
        tx.execute(
            "INSERT OR REPLACE INTO chats (id, kind, updated_at, deleted, payload, version, server_seq)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                chat.id,
                chat.kind,
                chat.updated_at,
                i32::from(chat.deleted),
                payload_str,
                chat.version,
                next_seq
            ],
        )
        .map_err(|e| format!("チャット保存失敗: {e}"))?;
        Self::write_last_sync_seq_in_tx(tx, next_seq)?;
        Self::append_change_log_in_tx(
            tx,
            ChangeLogEntry {
                server_seq: next_seq,
                entity_type: EntityType::Chat,
                entity_id: &chat.id,
                version: chat.version,
                deleted: chat.deleted,
                updated_at: &chat.updated_at,
                device_id,
            },
        )?;
        Ok(chat)
    }

    fn write_entity_in_tx(
        tx: &Transaction<'_>,
        mut entity: EntityRecord,
    ) -> Result<EntityRecord, String> {
        let next_seq = Self::read_last_sync_seq_in_tx(tx)? + 1;
        entity.server_seq = next_seq;
        let payload_str = serde_json::to_string(&entity.payload)
            .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
        tx.execute(
            "INSERT OR REPLACE INTO entities
             (entity_type, id, version, server_seq, deleted, updated_at, updated_by_device_id, payload)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                entity.entity_type.as_str(),
                entity.id,
                entity.version,
                next_seq,
                i32::from(entity.deleted),
                entity.updated_at,
                entity.updated_by_device_id,
                payload_str
            ],
        )
        .map_err(|e| format!("エンティティ保存失敗: {e}"))?;
        Self::write_last_sync_seq_in_tx(tx, next_seq)?;
        Self::append_change_log_in_tx(
            tx,
            ChangeLogEntry {
                server_seq: next_seq,
                entity_type: entity.entity_type,
                entity_id: &entity.id,
                version: entity.version,
                deleted: entity.deleted,
                updated_at: &entity.updated_at,
                device_id: &entity.updated_by_device_id,
            },
        )?;
        Ok(entity)
    }

    pub fn apply_sync_chats_v1(
        &self,
        incoming_chats: &[RemoteChatRecord],
    ) -> Result<Vec<RemoteChatRecord>, String> {
        if incoming_chats.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let mut mutated = Vec::new();

        for incoming in incoming_chats {
            let norm_ts = if incoming.updated_at.trim().is_empty() {
                format_utc_millis(Utc::now())
            } else {
                normalize_utc(&incoming.updated_at)
            };
            let existing = Self::load_chat_in_tx(&tx, &incoming.id)?;
            let replace = match existing.as_ref() {
                Some(ex) => match compare_timestamps(&norm_ts, &ex.updated_at) {
                    Ordering::Less => false,
                    Ordering::Equal => {
                        incoming.kind != ex.kind
                            || incoming.deleted != ex.deleted
                            || incoming.payload != ex.payload
                    }
                    Ordering::Greater => true,
                },
                None => true,
            };
            if replace {
                let next_version = existing.map(|c| c.version.max(1) + 1).unwrap_or(1);
                let stored = Self::write_chat_in_tx(
                    &tx,
                    RemoteChatRecord {
                        id: incoming.id.clone(),
                        kind: incoming.kind.clone(),
                        updated_at: norm_ts,
                        deleted: incoming.deleted,
                        payload: incoming.payload.clone(),
                        version: next_version,
                        server_seq: 0,
                    },
                    "",
                )?;
                mutated.push(stored);
            }
        }

        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(mutated)
    }

    pub fn query_v1_chats(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<RemoteChatRecord>, bool), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let trimmed = cursor.map(str::trim).filter(|c| !c.is_empty());

        let mut meta = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT id, updated_at FROM chats")
                .map_err(|e| format!("chatsメタ取得失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("chatsメタ読込失敗: {e}"))?;
            for row in rows {
                meta.push(row.map_err(|e| format!("chatsメタパース失敗: {e}"))?);
            }
        }

        let mut matched: Vec<(String, String)> = match trimmed {
            Some(raw) => {
                if let Some((ts, last_id)) = raw.split_once('|') {
                    meta.into_iter()
                        .filter(
                            |(id, updated_at)| match compare_timestamps(updated_at, ts) {
                                Ordering::Greater => true,
                                Ordering::Equal => id.as_str() > last_id,
                                Ordering::Less => false,
                            },
                        )
                        .collect()
                } else {
                    meta.into_iter()
                        .filter(|(_, updated_at)| {
                            compare_timestamps(updated_at, raw) == Ordering::Greater
                        })
                        .collect()
                }
            }
            None => meta,
        };

        matched.sort_by(|a, b| compare_timestamps(&a.1, &b.1).then_with(|| a.0.cmp(&b.0)));
        let has_more = matched.len() > limit;
        if has_more {
            matched.truncate(limit);
        }

        let mut out = Vec::with_capacity(matched.len());
        for (id, _) in matched {
            if let Some(chat) = Self::load_chat_in_tx(&tx, &id)? {
                out.push(chat);
            }
        }
        Ok((out, has_more))
    }

    fn prune_idempotency_keys_in_tx(
        tx: &Transaction<'_>,
        now: DateTime<Utc>,
    ) -> Result<(), String> {
        let cutoff = idempotency_cutoff_iso(now);
        tx.execute(
            "DELETE FROM idempotency_keys WHERE created_at < ?1",
            params![cutoff],
        )
        .map_err(|e| format!("idempotency_keys期限切れ削除失敗: {e}"))?;
        Ok(())
    }

    fn read_idempotency_in_tx(
        tx: &Transaction<'_>,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<String>, String> {
        let cutoff = idempotency_cutoff_iso(now);
        tx.query_row(
            "SELECT response_json FROM idempotency_keys WHERE key = ?1 AND created_at >= ?2",
            params![key, cutoff],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| format!("idempotency_keys取得失敗: {e}"))
    }

    fn write_idempotency_in_tx(
        tx: &Transaction<'_>,
        key: &str,
        device_id: &str,
        response_json: &str,
        now: DateTime<Utc>,
    ) -> Result<(), String> {
        Self::prune_idempotency_keys_in_tx(tx, now)?;
        let created_at = format_utc_millis(now);
        tx.execute(
            "INSERT OR REPLACE INTO idempotency_keys (key, device_id, response_json, created_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![key, device_id, response_json, created_at],
        )
        .map_err(|e| format!("idempotency_keys保存失敗: {e}"))?;
        Ok(())
    }

    pub fn get_idempotency_response(&self, key: &str) -> Result<Option<String>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::read_idempotency_in_tx(&tx, key, Utc::now())
    }

    pub fn put_idempotency_response(
        &self,
        key: &str,
        device_id: &str,
        response_json: &str,
    ) -> Result<(), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::write_idempotency_in_tx(&tx, key, device_id, response_json, Utc::now())?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
    }

    fn apply_v2_change_in_tx(
        tx: &Transaction<'_>,
        device_id: &str,
        change: &V2ChangeInput,
        now: DateTime<Utc>,
    ) -> Result<(CachedSyncOutcome, Option<SseMessage>), String> {
        if change.id.trim().is_empty() {
            return Ok((
                CachedSyncOutcome::Failed(V2FailedItem {
                    entity_type: change.entity_type,
                    id: change.id.clone(),
                    error: "エンティティIDが空です".to_string(),
                }),
                None,
            ));
        }

        let norm_ts = if change.updated_at.trim().is_empty() {
            format_utc_millis(now)
        } else {
            normalize_utc(&change.updated_at)
        };

        match change.entity_type {
            EntityType::Note => {
                let (cleaned_payload, allow_clear) =
                    extract_and_strip_allow_clear(change.payload.clone());
                let existing = Self::load_note_in_tx(tx, &change.id)?;

                if let Some(ex) = existing.as_ref() {
                    if change.deleted == ex.deleted && cleaned_payload == ex.payload {
                        return Ok((
                            CachedSyncOutcome::Accepted(V2AcceptedItem {
                                entity_type: EntityType::Note,
                                id: ex.id.clone(),
                                version: ex.version.max(1),
                                server_seq: ex.sync_seq,
                                updated_at: ex.updated_at.clone(),
                            }),
                            None,
                        ));
                    }
                }

                if let Some(base_ver) = change.base_version {
                    let expected_ver = existing.as_ref().map(|n| n.version.max(1)).unwrap_or(0);
                    if base_ver != expected_ver {
                        let conflict = match existing {
                            Some(ex) => V2ConflictItem {
                                entity_type: EntityType::Note,
                                id: ex.id,
                                reason: "version_mismatch".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.sync_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at,
                                device_id: ex.device_id,
                                payload: ex.payload,
                            },
                            None => V2ConflictItem {
                                entity_type: EntityType::Note,
                                id: change.id.clone(),
                                reason: "version_mismatch".to_string(),
                                server_version: 0,
                                server_seq: 0,
                                deleted: true,
                                updated_at: String::new(),
                                device_id: String::new(),
                                payload: Value::Null,
                            },
                        };
                        return Ok((CachedSyncOutcome::Conflict(conflict), None));
                    }
                } else if let Some(ex) = existing.as_ref() {
                    if compare_timestamps(&norm_ts, &ex.updated_at) != Ordering::Greater {
                        return Ok((
                            CachedSyncOutcome::Conflict(V2ConflictItem {
                                entity_type: EntityType::Note,
                                id: ex.id.clone(),
                                reason: "stale_timestamp".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.sync_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at.clone(),
                                device_id: ex.device_id.clone(),
                                payload: ex.payload.clone(),
                            }),
                            None,
                        ));
                    }
                }

                if let Some(ex) = existing.as_ref() {
                    if !change.deleted
                        && !ex.deleted
                        && segment_count(&ex.payload) > 0
                        && segment_count(&cleaned_payload) == 0
                        && !allow_clear
                    {
                        return Ok((
                            CachedSyncOutcome::Conflict(V2ConflictItem {
                                entity_type: EntityType::Note,
                                id: ex.id.clone(),
                                reason: "empty_segments_overwrite".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.sync_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at.clone(),
                                device_id: ex.device_id.clone(),
                                payload: ex.payload.clone(),
                            }),
                            None,
                        ));
                    }
                    let reason = if change.deleted && !ex.deleted {
                        "before_delete"
                    } else {
                        "before_update"
                    };
                    Self::archive_and_prune_revisions_in_tx(tx, ex, reason, now)?;
                }

                let next_version = existing.as_ref().map(|n| n.version.max(1) + 1).unwrap_or(1);
                let stored = Self::write_note_in_tx(
                    tx,
                    change.id.clone(),
                    norm_ts,
                    change.deleted,
                    device_id.to_string(),
                    cleaned_payload,
                    next_version,
                )?;
                let sse = SseMessage::change_from_note(&stored);
                Ok((
                    CachedSyncOutcome::Accepted(V2AcceptedItem {
                        entity_type: EntityType::Note,
                        id: stored.id,
                        version: stored.version,
                        server_seq: stored.sync_seq,
                        updated_at: stored.updated_at,
                    }),
                    Some(sse),
                ))
            }
            EntityType::Chat => {
                let existing = Self::load_chat_in_tx(tx, &change.id)?;
                if let Some(ex) = existing.as_ref() {
                    if change.deleted == ex.deleted && change.payload == ex.payload {
                        return Ok((
                            CachedSyncOutcome::Accepted(V2AcceptedItem {
                                entity_type: EntityType::Chat,
                                id: ex.id.clone(),
                                version: ex.version.max(1),
                                server_seq: ex.server_seq,
                                updated_at: ex.updated_at.clone(),
                            }),
                            None,
                        ));
                    }
                }
                if let Some(base_ver) = change.base_version {
                    let expected_ver = existing.as_ref().map(|c| c.version.max(1)).unwrap_or(0);
                    if base_ver != expected_ver {
                        let conflict = match existing {
                            Some(ex) => V2ConflictItem {
                                entity_type: EntityType::Chat,
                                id: ex.id,
                                reason: "version_mismatch".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.server_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at,
                                device_id: String::new(),
                                payload: ex.payload,
                            },
                            None => V2ConflictItem {
                                entity_type: EntityType::Chat,
                                id: change.id.clone(),
                                reason: "version_mismatch".to_string(),
                                server_version: 0,
                                server_seq: 0,
                                deleted: true,
                                updated_at: String::new(),
                                device_id: String::new(),
                                payload: Value::Null,
                            },
                        };
                        return Ok((CachedSyncOutcome::Conflict(conflict), None));
                    }
                } else if let Some(ex) = existing.as_ref() {
                    if compare_timestamps(&norm_ts, &ex.updated_at) != Ordering::Greater {
                        return Ok((
                            CachedSyncOutcome::Conflict(V2ConflictItem {
                                entity_type: EntityType::Chat,
                                id: ex.id.clone(),
                                reason: "stale_timestamp".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.server_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at.clone(),
                                device_id: String::new(),
                                payload: ex.payload.clone(),
                            }),
                            None,
                        ));
                    }
                }
                let kind = change
                    .payload
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
                    .or_else(|| existing.as_ref().map(|c| c.kind.clone()))
                    .unwrap_or_else(|| "main".to_string());
                let next_version = existing.as_ref().map(|c| c.version.max(1) + 1).unwrap_or(1);
                let stored = Self::write_chat_in_tx(
                    tx,
                    RemoteChatRecord {
                        id: change.id.clone(),
                        kind,
                        updated_at: norm_ts,
                        deleted: change.deleted,
                        payload: change.payload.clone(),
                        version: next_version,
                        server_seq: 0,
                    },
                    device_id,
                )?;
                let sse = SseMessage::change_from_chat(&stored);
                Ok((
                    CachedSyncOutcome::Accepted(V2AcceptedItem {
                        entity_type: EntityType::Chat,
                        id: stored.id,
                        version: stored.version,
                        server_seq: stored.server_seq,
                        updated_at: stored.updated_at,
                    }),
                    Some(sse),
                ))
            }
            EntityType::Folder | EntityType::Recipe | EntityType::Dictionary => {
                let existing = Self::load_entity_in_tx(tx, change.entity_type, &change.id)?;
                if let Some(ex) = existing.as_ref() {
                    if change.deleted == ex.deleted && change.payload == ex.payload {
                        return Ok((
                            CachedSyncOutcome::Accepted(V2AcceptedItem {
                                entity_type: change.entity_type,
                                id: ex.id.clone(),
                                version: ex.version.max(1),
                                server_seq: ex.server_seq,
                                updated_at: ex.updated_at.clone(),
                            }),
                            None,
                        ));
                    }
                }
                if let Some(base_ver) = change.base_version {
                    let expected_ver = existing.as_ref().map(|e| e.version.max(1)).unwrap_or(0);
                    if base_ver != expected_ver {
                        let conflict = match existing {
                            Some(ex) => V2ConflictItem {
                                entity_type: ex.entity_type,
                                id: ex.id,
                                reason: "version_mismatch".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.server_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at,
                                device_id: ex.updated_by_device_id,
                                payload: ex.payload,
                            },
                            None => V2ConflictItem {
                                entity_type: change.entity_type,
                                id: change.id.clone(),
                                reason: "version_mismatch".to_string(),
                                server_version: 0,
                                server_seq: 0,
                                deleted: true,
                                updated_at: String::new(),
                                device_id: String::new(),
                                payload: Value::Null,
                            },
                        };
                        return Ok((CachedSyncOutcome::Conflict(conflict), None));
                    }
                } else if let Some(ex) = existing.as_ref() {
                    if compare_timestamps(&norm_ts, &ex.updated_at) != Ordering::Greater {
                        return Ok((
                            CachedSyncOutcome::Conflict(V2ConflictItem {
                                entity_type: ex.entity_type,
                                id: ex.id.clone(),
                                reason: "stale_timestamp".to_string(),
                                server_version: ex.version.max(1),
                                server_seq: ex.server_seq,
                                deleted: ex.deleted,
                                updated_at: ex.updated_at.clone(),
                                device_id: ex.updated_by_device_id.clone(),
                                payload: ex.payload.clone(),
                            }),
                            None,
                        ));
                    }
                }
                let next_version = existing.as_ref().map(|e| e.version.max(1) + 1).unwrap_or(1);
                let stored = Self::write_entity_in_tx(
                    tx,
                    EntityRecord {
                        entity_type: change.entity_type,
                        id: change.id.clone(),
                        version: next_version,
                        server_seq: 0,
                        deleted: change.deleted,
                        updated_at: norm_ts,
                        updated_by_device_id: device_id.to_string(),
                        payload: change.payload.clone(),
                    },
                )?;
                let sse = SseMessage::Change {
                    latest_seq: stored.server_seq,
                    entity_type: stored.entity_type.as_str().to_string(),
                    entity_id: stored.id.clone(),
                    version: stored.version,
                    deleted: stored.deleted,
                };
                Ok((
                    CachedSyncOutcome::Accepted(V2AcceptedItem {
                        entity_type: stored.entity_type,
                        id: stored.id,
                        version: stored.version,
                        server_seq: stored.server_seq,
                        updated_at: stored.updated_at,
                    }),
                    Some(sse),
                ))
            }
        }
    }

    pub fn apply_v2_sync(&self, req: &V2SyncRequest) -> Result<V2SyncBatchOutput, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let now = Utc::now();
        let device_id = req.device_id.trim();

        let mut accepted = Vec::new();
        let mut conflicts = Vec::new();
        let mut failed = Vec::new();
        let mut sse_events = Vec::new();

        for change in &req.changes {
            let idem_key = match validate_idempotency_key(change.idempotency_key.as_deref()) {
                Ok(opt) => opt.map(|k| format!("sync:{k}")),
                Err(msg) => {
                    failed.push(V2FailedItem {
                        entity_type: change.entity_type,
                        id: change.id.clone(),
                        error: msg,
                    });
                    continue;
                }
            };

            if let Some(ref key) = idem_key {
                if let Some(cached_json) = Self::read_idempotency_in_tx(&tx, key, now)? {
                    if let Ok(cached) = serde_json::from_str::<CachedSyncOutcome>(&cached_json) {
                        match cached {
                            CachedSyncOutcome::Accepted(item) => accepted.push(item),
                            CachedSyncOutcome::Conflict(item) => conflicts.push(item),
                            CachedSyncOutcome::Failed(item) => failed.push(item),
                        }
                        continue;
                    }
                }
            }

            let (outcome, maybe_sse) = Self::apply_v2_change_in_tx(&tx, device_id, change, now)?;
            if let Some(ref key) = idem_key {
                let encoded = serde_json::to_string(&outcome)
                    .map_err(|e| format!("idempotencyシリアライズ失敗: {e}"))?;
                Self::write_idempotency_in_tx(&tx, key, device_id, &encoded, now)?;
            }
            if let Some(sse) = maybe_sse {
                sse_events.push(sse);
            }
            match outcome {
                CachedSyncOutcome::Accepted(item) => accepted.push(item),
                CachedSyncOutcome::Conflict(item) => conflicts.push(item),
                CachedSyncOutcome::Failed(item) => failed.push(item),
            }
        }

        let latest_seq = Self::read_last_sync_seq_in_tx(&tx)?;
        let since_seq = req.since_seq.max(0);
        let limit = req.limit.unwrap_or(200).clamp(1, 500);

        let mut log_rows: Vec<(i64, String, String, i64, bool, String, String)> = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT cl.server_seq, cl.entity_type, cl.entity_id, cl.version, cl.deleted, cl.updated_at, cl.device_id
                     FROM change_log cl
                     WHERE cl.server_seq > ?1
                       AND cl.server_seq = (
                           SELECT MAX(c2.server_seq)
                           FROM change_log c2
                           WHERE c2.entity_type = cl.entity_type
                             AND c2.entity_id = cl.entity_id
                       )
                     ORDER BY cl.server_seq ASC
                     LIMIT ?2",
                )
                .map_err(|e| format!("change_logクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map(params![since_seq, (limit + 1) as i64], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i32>(4)? != 0,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                    ))
                })
                .map_err(|e| format!("change_log読込失敗: {e}"))?;
            for row in rows {
                log_rows.push(row.map_err(|e| format!("change_log行パース失敗: {e}"))?);
            }
        }

        let has_more = log_rows.len() > limit;
        if has_more {
            log_rows.truncate(limit);
        }

        let mut changes = Vec::with_capacity(log_rows.len());
        for (seq, raw_type, entity_id, log_version, log_deleted, log_updated_at, log_device_id) in
            log_rows
        {
            let Some(entity_type) = EntityType::from_db_str(&raw_type) else {
                continue;
            };
            let item = match entity_type {
                EntityType::Note => match Self::load_note_in_tx(&tx, &entity_id)? {
                    Some(n) => V2ChangeItem {
                        server_seq: seq,
                        entity_type,
                        id: n.id,
                        version: n.version.max(1),
                        deleted: n.deleted,
                        updated_at: n.updated_at,
                        device_id: n.device_id,
                        payload: n.payload,
                    },
                    None => V2ChangeItem {
                        server_seq: seq,
                        entity_type,
                        id: entity_id,
                        version: log_version.max(1),
                        deleted: log_deleted,
                        updated_at: log_updated_at,
                        device_id: log_device_id,
                        payload: Value::Null,
                    },
                },
                EntityType::Chat => match Self::load_chat_in_tx(&tx, &entity_id)? {
                    Some(c) => {
                        let mut payload = c.payload;
                        if let Some(obj) = payload.as_object_mut() {
                            obj.entry("kind".to_string())
                                .or_insert_with(|| Value::String(c.kind.clone()));
                        }
                        V2ChangeItem {
                            server_seq: seq,
                            entity_type,
                            id: c.id,
                            version: c.version.max(1),
                            deleted: c.deleted,
                            updated_at: c.updated_at,
                            device_id: log_device_id,
                            payload,
                        }
                    }
                    None => V2ChangeItem {
                        server_seq: seq,
                        entity_type,
                        id: entity_id,
                        version: log_version.max(1),
                        deleted: log_deleted,
                        updated_at: log_updated_at,
                        device_id: log_device_id,
                        payload: Value::Null,
                    },
                },
                EntityType::Folder | EntityType::Recipe | EntityType::Dictionary => {
                    match Self::load_entity_in_tx(&tx, entity_type, &entity_id)? {
                        Some(e) => V2ChangeItem {
                            server_seq: seq,
                            entity_type: e.entity_type,
                            id: e.id,
                            version: e.version.max(1),
                            deleted: e.deleted,
                            updated_at: e.updated_at,
                            device_id: e.updated_by_device_id,
                            payload: e.payload,
                        },
                        None => V2ChangeItem {
                            server_seq: seq,
                            entity_type,
                            id: entity_id,
                            version: log_version.max(1),
                            deleted: log_deleted,
                            updated_at: log_updated_at,
                            device_id: log_device_id,
                            payload: Value::Null,
                        },
                    }
                }
            };
            changes.push(item);
        }

        let next_seq = changes.last().map(|c| c.server_seq).unwrap_or(latest_seq);
        if !device_id.is_empty() {
            let now_iso = format_utc_millis(now);
            tx.execute(
                "INSERT INTO devices (device_id, device_name, platform, app_version, last_seen_at, last_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(device_id) DO UPDATE SET
                     device_name = CASE WHEN excluded.device_name != '' THEN excluded.device_name ELSE devices.device_name END,
                     platform = CASE WHEN excluded.platform != '' THEN excluded.platform ELSE devices.platform END,
                     app_version = CASE WHEN excluded.app_version != '' THEN excluded.app_version ELSE devices.app_version END,
                     last_seen_at = excluded.last_seen_at,
                     last_seq = excluded.last_seq",
                params![
                    device_id,
                    req.device_name.trim(),
                    req.platform.trim(),
                    req.app_version.trim(),
                    now_iso,
                    next_seq
                ],
            )
            .map_err(|e| format!("devices更新失敗: {e}"))?;
        }

        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(V2SyncBatchOutput {
            response: V2SyncResponse {
                protocol_version: 2,
                server_time: format_utc_millis(now),
                latest_seq,
                next_seq,
                has_more,
                accepted,
                conflicts,
                failed,
                changes,
            },
            sse_events,
        })
    }

    pub fn entity_counts(&self) -> Result<EntityCounts, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let note: i64 = conn
            .query_row("SELECT COUNT(*) FROM notes WHERE deleted = 0", [], |r| {
                r.get(0)
            })
            .map_err(|e| format!("notes件数取得失敗: {e}"))?;
        let chat: i64 = conn
            .query_row("SELECT COUNT(*) FROM chats WHERE deleted = 0", [], |r| {
                r.get(0)
            })
            .map_err(|e| format!("chats件数取得失敗: {e}"))?;
        let mut counts = EntityCounts {
            note,
            chat,
            ..EntityCounts::default()
        };
        let mut stmt = conn
            .prepare(
                "SELECT entity_type, COUNT(*) FROM entities WHERE deleted = 0 GROUP BY entity_type",
            )
            .map_err(|e| format!("entities件数クエリ失敗: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(|e| format!("entities件数読込失敗: {e}"))?;
        for row in rows {
            let (kind, n) = row.map_err(|e| format!("entities件数パース失敗: {e}"))?;
            match kind.as_str() {
                "folder" => counts.folder = n,
                "recipe" => counts.recipe = n,
                "dictionary" => counts.dictionary = n,
                _ => {}
            }
        }
        Ok(counts)
    }

    pub fn list_devices(&self) -> Result<Vec<DeviceInfo>, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT device_id, device_name, platform, app_version, last_seen_at, last_seq
                 FROM devices
                 ORDER BY last_seen_at DESC, device_id ASC",
            )
            .map_err(|e| format!("devices一覧クエリ失敗: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok(DeviceInfo {
                    device_id: row.get(0)?,
                    device_name: row.get(1)?,
                    platform: row.get(2)?,
                    app_version: row.get(3)?,
                    last_seen_at: row.get(4)?,
                    last_seq: row.get(5)?,
                })
            })
            .map_err(|e| format!("devices一覧読込失敗: {e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("devices行パース失敗: {e}"))?);
        }
        Ok(out)
    }

    fn purge_expired_presences_in_tx(
        tx: &Transaction<'_>,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<(), String> {
        let ttl = Duration::seconds(ttl_secs);
        let mut expired = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT note_id, heartbeat_at FROM presences")
                .map_err(|e| format!("presences期限確認クエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("presences期限確認読込失敗: {e}"))?;
            for row in rows {
                let (note_id, hb_raw) =
                    row.map_err(|e| format!("presences期限確認パース失敗: {e}"))?;
                let is_expired = match parse_rfc3339_utc(&hb_raw) {
                    Some(hb) => now.signed_duration_since(hb) >= ttl,
                    None => true,
                };
                if is_expired {
                    expired.push(note_id);
                }
            }
        }
        for note_id in expired {
            tx.execute("DELETE FROM presences WHERE note_id = ?1", params![note_id])
                .map_err(|e| format!("期限切れプレゼンス削除失敗: {e}"))?;
        }
        Ok(())
    }

    pub fn purge_expired_presences(&self, ttl_secs: i64, now: DateTime<Utc>) -> Result<(), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::purge_expired_presences_in_tx(&tx, ttl_secs, now)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
    }

    pub fn list_presences(
        &self,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<Vec<PresenceInfo>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::purge_expired_presences_in_tx(&tx, ttl_secs, now)?;
        let mut list = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT note_id, device_id, device_name, heartbeat_at
                     FROM presences ORDER BY note_id ASC",
                )
                .map_err(|e| format!("presencesクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(PresenceInfo {
                        note_id: row.get(0)?,
                        device_id: row.get(1)?,
                        device_name: row.get(2)?,
                        heartbeat_at: row.get(3)?,
                    })
                })
                .map_err(|e| format!("presences読込失敗: {e}"))?;
            for row in rows {
                list.push(row.map_err(|e| format!("presences行パース失敗: {e}"))?);
            }
        }
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(list)
    }

    pub fn active_presence_count(
        &self,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<usize, String> {
        Ok(self.list_presences(ttl_secs, now)?.len())
    }

    pub fn upsert_presence_checked(
        &self,
        incoming: &PresenceInfo,
        force: bool,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<Result<(), PresenceInfo>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        Self::purge_expired_presences_in_tx(&tx, ttl_secs, now)?;
        let existing: Option<PresenceInfo> = tx
            .query_row(
                "SELECT note_id, device_id, device_name, heartbeat_at
                 FROM presences WHERE note_id = ?1",
                params![incoming.note_id],
                |row| {
                    Ok(PresenceInfo {
                        note_id: row.get(0)?,
                        device_id: row.get(1)?,
                        device_name: row.get(2)?,
                        heartbeat_at: row.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(|e| format!("プレゼンス既存確認失敗: {e}"))?;

        if let Some(cur) = existing {
            if cur.device_id != incoming.device_id && !force {
                tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
                return Ok(Err(cur));
            }
        }

        tx.execute(
            "INSERT OR REPLACE INTO presences (note_id, device_id, device_name, heartbeat_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                incoming.note_id,
                incoming.device_id,
                incoming.device_name,
                incoming.heartbeat_at
            ],
        )
        .map_err(|e| format!("プレゼンス保存失敗: {e}"))?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(Ok(()))
    }

    pub fn delete_presence_if_owner(&self, note_id: &str, device_id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let deleted = conn
            .execute(
                "DELETE FROM presences WHERE note_id = ?1 AND device_id = ?2",
                params![note_id, device_id],
            )
            .map_err(|e| format!("プレゼンス削除失敗: {e}"))?;
        Ok(deleted > 0)
    }

    // ---- MCP direct SQLite query helpers ----

    pub fn list_active_notes_for_mcp(
        &self,
        folder: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<RemoteNote>, usize), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let mut rows_meta: Vec<(String, String)> = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT id,
                            CASE
                                WHEN json_valid(payload) AND COALESCE(json_extract(payload, '$.created_at'), '') != ''
                                THEN json_extract(payload, '$.created_at')
                                ELSE updated_at
                            END AS sort_ts
                     FROM notes
                     WHERE deleted = 0
                       AND (?1 IS NULL OR (json_valid(payload) AND json_extract(payload, '$.folder_id') = ?1))",
                )
                .map_err(|e| format!("MCPノート一覧メタクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map(params![folder], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("MCPノート一覧メタ読込失敗: {e}"))?;
            for row in rows {
                rows_meta.push(row.map_err(|e| format!("MCPノート一覧メタパース失敗: {e}"))?);
            }
        }
        rows_meta.sort_by(|a, b| compare_timestamps(&b.1, &a.1).then_with(|| a.0.cmp(&b.0)));
        let total = rows_meta.len();
        let mut out = Vec::new();
        for (id, _) in rows_meta.into_iter().skip(offset).take(limit) {
            if let Some(note) = Self::load_note_in_tx(&tx, &id)? {
                out.push(note);
            }
        }
        Ok((out, total))
    }

    pub fn search_notes_for_mcp(
        &self,
        query: &str,
        folder: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RemoteNote>, String> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            let (notes, _) = self.list_active_notes_for_mcp(folder, 0, limit)?;
            return Ok(notes);
        }
        let q_lower = trimmed.to_lowercase();
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;

        let mut results: Vec<RemoteNote> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        // 1. Fast FTS5 pass for ASCII keyword queries
        if let Some(fts_query) = build_fts_query(trimmed) {
            let sql = "SELECT n.id, n.updated_at, n.deleted, n.device_id, n.payload, n.sync_seq, n.version
                       FROM notes_fts f
                       JOIN notes n ON n.id = f.id
                       WHERE n.deleted = 0
                         AND notes_fts MATCH ?1
                         AND (?2 IS NULL OR (json_valid(n.payload) AND json_extract(n.payload, '$.folder_id') = ?2))
                       ORDER BY bm25(notes_fts), n.id ASC
                       LIMIT ?3";
            if let Ok(mut stmt) = tx.prepare(sql) {
                if let Ok(rows) = stmt.query_map(
                    params![fts_query, folder, (limit.saturating_mul(2)) as i64],
                    Self::row_to_note,
                ) {
                    for row in rows.flatten() {
                        if note_payload_matches_query(&row.payload, &q_lower)
                            && seen.insert(row.id.clone())
                        {
                            results.push(row);
                            if results.len() >= limit {
                                return Ok(results);
                            }
                        }
                    }
                }
            }
        }

        // 2. SQL LIKE fallback for CJK substrings, special chars, or partial FTS5 hits
        let like_pattern = format!("%{}%", escape_sql_like(&q_lower));
        let mut candidates: Vec<RemoteNote> = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT id, updated_at, deleted, device_id, payload, sync_seq, version
                     FROM notes
                     WHERE deleted = 0
                       AND (?1 IS NULL OR (json_valid(payload) AND json_extract(payload, '$.folder_id') = ?1))
                       AND (LOWER(payload) LIKE ?2 ESCAPE '\\')",
                )
                .map_err(|e| format!("notes検索LIKEクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map(params![folder, like_pattern], Self::row_to_note)
                .map_err(|e| format!("notes検索LIKE読込失敗: {e}"))?;
            for row in rows {
                let note = row.map_err(|e| format!("notes検索LIKEパース失敗: {e}"))?;
                if !seen.contains(&note.id) && note_payload_matches_query(&note.payload, &q_lower) {
                    candidates.push(note);
                }
            }
        }
        candidates.sort_by(|a, b| {
            let ka = sort_key(&a.payload, &a.updated_at);
            let kb = sort_key(&b.payload, &b.updated_at);
            compare_timestamps(&kb, &ka).then_with(|| a.id.cmp(&b.id))
        });
        for note in candidates {
            if seen.insert(note.id.clone()) {
                results.push(note);
                if results.len() >= limit {
                    break;
                }
            }
        }
        Ok(results)
    }

    pub fn list_folders_for_mcp(&self) -> Result<Vec<Value>, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT json_extract(payload, '$.folder_id') AS fid,
                        COALESCE(json_extract(payload, '$.folder_name'), '') AS fname
                 FROM notes
                 WHERE deleted = 0
                   AND json_valid(payload)
                   AND COALESCE(json_extract(payload, '$.folder_id'), '') != ''
                 ORDER BY fid ASC",
            )
            .map_err(|e| format!("foldersクエリ失敗: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|e| format!("folders読込失敗: {e}"))?;
        let mut seen = std::collections::BTreeMap::<String, String>::new();
        for row in rows {
            let (fid, fname) = row.map_err(|e| format!("foldersパース失敗: {e}"))?;
            let display = if fname.is_empty() { fid.clone() } else { fname };
            seen.entry(fid).or_insert(display);
        }
        Ok(seen
            .into_iter()
            .map(|(id, name)| json!({ "id": id, "name": name }))
            .collect())
    }

    pub fn list_active_chats_for_mcp(
        &self,
        kind: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RemoteChatRecord>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let mut meta = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT id, updated_at FROM chats
                     WHERE deleted = 0
                       AND (?1 IS NULL OR kind = ?1)",
                )
                .map_err(|e| format!("MCPチャット一覧メタクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map(params![kind], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("MCPチャット一覧メタ読込失敗: {e}"))?;
            for row in rows {
                meta.push(row.map_err(|e| format!("MCPチャット一覧メタパース失敗: {e}"))?);
            }
        }
        meta.sort_by(|a, b| compare_timestamps(&b.1, &a.1).then_with(|| a.0.cmp(&b.0)));
        meta.truncate(limit);
        let mut out = Vec::with_capacity(meta.len());
        for (id, _) in meta {
            if let Some(chat) = Self::load_chat_in_tx(&tx, &id)? {
                out.push(chat);
            }
        }
        Ok(out)
    }

    pub fn search_chats_for_mcp(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<RemoteChatRecord>, String> {
        let q_lower = query.trim().to_lowercase();
        if q_lower.is_empty() {
            return self.list_active_chats_for_mcp(None, limit);
        }
        let like_pattern = format!("%{}%", escape_sql_like(&q_lower));
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT id, kind, updated_at, deleted, payload, version, server_seq
                 FROM chats
                 WHERE deleted = 0
                   AND (LOWER(id) LIKE ?1 ESCAPE '\\'
                        OR LOWER(kind) LIKE ?1 ESCAPE '\\'
                        OR LOWER(payload) LIKE ?1 ESCAPE '\\')",
            )
            .map_err(|e| format!("chats検索クエリ失敗: {e}"))?;
        let rows = stmt
            .query_map(params![like_pattern], Self::row_to_chat)
            .map_err(|e| format!("chats検索読込失敗: {e}"))?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row.map_err(|e| format!("chats検索パース失敗: {e}"))?);
        }
        items.sort_by(|a, b| {
            compare_timestamps(&b.updated_at, &a.updated_at).then_with(|| a.id.cmp(&b.id))
        });
        items.truncate(limit);
        Ok(items)
    }

    pub fn migrate_from_json_if_needed(&self, legacy_json_path: &Path) -> Result<bool, String> {
        if !legacy_json_path.is_file() {
            return Ok(false);
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let note_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0))
            .map_err(|e| format!("件数確認失敗: {e}"))?;
        let chat_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM chats", [], |r| r.get(0))
            .map_err(|e| format!("件数確認失敗: {e}"))?;
        if note_count > 0 || chat_count > 0 {
            return Ok(false);
        }

        let raw =
            fs::read_to_string(legacy_json_path).map_err(|e| format!("旧JSON読込失敗: {e}"))?;
        let legacy: ServerStore =
            serde_json::from_str(&raw).map_err(|e| format!("旧JSONパース失敗: {e}"))?;

        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for note in legacy.notes.values() {
            let payload_str = serde_json::to_string(&note.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload, sync_seq, version)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    note.id,
                    note.updated_at,
                    i32::from(note.deleted),
                    note.device_id,
                    payload_str,
                    note.sync_seq,
                    note.version.max(1)
                ],
            )
            .map_err(|e| format!("ノート移行失敗: {e}"))?;
        }
        for chat in legacy.chats.values() {
            let payload_str = serde_json::to_string(&chat.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO chats (id, kind, updated_at, deleted, payload, version, server_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    chat.id,
                    chat.kind,
                    chat.updated_at,
                    i32::from(chat.deleted),
                    payload_str,
                    chat.version.max(1),
                    chat.server_seq
                ],
            )
            .map_err(|e| format!("チャット移行失敗: {e}"))?;
        }
        for p in legacy.presences.values() {
            tx.execute(
                "INSERT OR REPLACE INTO presences (note_id, device_id, device_name, heartbeat_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![p.note_id, p.device_id, p.device_name, p.heartbeat_at],
            )
            .map_err(|e| format!("プレゼンス移行失敗: {e}"))?;
        }
        Self::backfill_v2_in_tx(&tx)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;

        let bak = legacy_json_path.with_extension("json.pre-sqlite.bak");
        let _ = fs::rename(legacy_json_path, bak);
        Ok(true)
    }

    pub fn quick_check(&self) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare("PRAGMA quick_check")
            .map_err(|e| format!("quick_checkクエリ失敗: {e}"))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| format!("quick_check実行失敗: {e}"))?;
        let mut messages = Vec::new();
        for row in rows {
            messages.push(row.map_err(|e| format!("quick_check行読込失敗: {e}"))?);
        }
        if messages.len() == 1 && messages[0].eq_ignore_ascii_case("ok") {
            Ok(())
        } else {
            Err(format!(
                "SQLite quick_check failed: {}",
                messages.join("; ")
            ))
        }
    }

    pub fn wal_checkpoint_truncate(&self) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let (busy, log, checkpointed): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|e| format!("WALチェックポイント失敗: {e}"))?;
        if busy != 0 {
            return Err(format!(
                "WAL checkpoint busy (busy={busy}, log={log}, checkpointed={checkpointed})"
            ));
        }
        Ok(())
    }

    pub fn backup_if_due(
        &self,
        backup_dir: &Path,
        keep: usize,
        min_interval_hours: u64,
    ) -> Result<Option<PathBuf>, String> {
        fs::create_dir_all(backup_dir)
            .map_err(|e| format!("バックアップディレクトリ作成失敗: {e}"))?;

        let mut existing: Vec<(String, PathBuf, Option<SystemTime>)> = Vec::new();
        for entry in fs::read_dir(backup_dir)
            .map_err(|e| format!("バックアップディレクトリ読込失敗: {e}"))?
        {
            let entry = entry.map_err(|e| format!("バックアップエントリ読込失敗: {e}"))?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !is_auto_backup_name(name) {
                continue;
            }
            let modified = entry.metadata().ok().and_then(|m| m.modified().ok());
            existing.push((name.to_string(), path, modified));
        }

        if min_interval_hours > 0 {
            let min_age = StdDuration::from_secs(min_interval_hours.saturating_mul(3600));
            let now = SystemTime::now();
            if existing.iter().any(|(_, _, modified)| {
                modified
                    .and_then(|m| now.duration_since(m).ok())
                    .map(|age| age < min_age)
                    .unwrap_or(false)
            }) {
                return Ok(None);
            }
        }

        let stamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let mut target =
            backup_dir.join(format!("{AUTO_BACKUP_PREFIX}{stamp}{AUTO_BACKUP_SUFFIX}"));
        let mut suffix_idx = 1u32;
        while target.exists() {
            target = backup_dir.join(format!(
                "{AUTO_BACKUP_PREFIX}{stamp}-{suffix_idx:03}{AUTO_BACKUP_SUFFIX}"
            ));
            suffix_idx += 1;
        }
        let target_str = target.to_string_lossy().to_string();
        {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("VACUUM INTO ?1", params![target_str])
                .map_err(|e| format!("VACUUM INTO バックアップ失敗: {e}"))?;
        }

        if let Some(name) = target.file_name().and_then(|n| n.to_str()) {
            let modified = fs::metadata(&target).ok().and_then(|m| m.modified().ok());
            existing.push((name.to_string(), target.clone(), modified));
        }

        existing.sort_by(|a, b| b.0.cmp(&a.0));
        if keep > 0 && existing.len() > keep {
            for (_, old_path, _) in existing.into_iter().skip(keep) {
                let _ = fs::remove_file(old_path);
            }
        }

        Ok(Some(target))
    }

    #[cfg(test)]
    pub fn seed_notes_for_test(&self, notes: &[RemoteNote]) -> Result<(), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for note in notes {
            let payload_str = serde_json::to_string(&note.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload, sync_seq, version)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    note.id,
                    note.updated_at,
                    i32::from(note.deleted),
                    note.device_id,
                    payload_str,
                    note.sync_seq,
                    note.version.max(1)
                ],
            )
            .map_err(|e| format!("ノート保存失敗: {e}"))?;
        }
        Self::backfill_v2_in_tx(&tx)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
    }

    #[cfg(test)]
    pub fn seed_chats_for_test(&self, chats: &[RemoteChatRecord]) -> Result<(), String> {
        if chats.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for chat in chats {
            let payload_str = serde_json::to_string(&chat.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO chats (id, kind, updated_at, deleted, payload, version, server_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    chat.id,
                    chat.kind,
                    chat.updated_at,
                    i32::from(chat.deleted),
                    payload_str,
                    chat.version.max(1),
                    chat.server_seq
                ],
            )
            .map_err(|e| format!("チャット保存失敗: {e}"))?;
        }
        Self::backfill_v2_in_tx(&tx)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
    }

    #[cfg(test)]
    pub fn upsert_presence(&self, p: &PresenceInfo) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO presences (note_id, device_id, device_name, heartbeat_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![p.note_id, p.device_id, p.device_name, p.heartbeat_at],
        )
        .map_err(|e| format!("プレゼンス保存失敗: {e}"))?;
        Ok(())
    }

    #[cfg(test)]
    pub fn load_snapshot(&self) -> Result<ServerStore, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut notes = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT id, updated_at, deleted, device_id, payload, sync_seq, version FROM notes")
                .map_err(|e| format!("notesクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], Self::row_to_note)
                .map_err(|e| format!("notes読込失敗: {e}"))?;
            for r in rows {
                let r = r.map_err(|e| format!("notes行読込失敗: {e}"))?;
                notes.insert(r.id.clone(), r);
            }
        }

        let mut chats = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT id, kind, updated_at, deleted, payload, version, server_seq FROM chats",
                )
                .map_err(|e| format!("chatsクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], Self::row_to_chat)
                .map_err(|e| format!("chats読込失敗: {e}"))?;
            for r in rows {
                let r = r.map_err(|e| format!("chats行読込失敗: {e}"))?;
                chats.insert(r.id.clone(), r);
            }
        }

        let mut presences = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT note_id, device_id, device_name, heartbeat_at FROM presences")
                .map_err(|e| format!("presencesクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(PresenceInfo {
                        note_id: row.get(0)?,
                        device_id: row.get(1)?,
                        device_name: row.get(2)?,
                        heartbeat_at: row.get(3)?,
                    })
                })
                .map_err(|e| format!("presences読込失敗: {e}"))?;
            for r in rows {
                let r = r.map_err(|e| format!("presences行読込失敗: {e}"))?;
                presences.insert(r.note_id.clone(), r);
            }
        }

        Ok(ServerStore {
            notes,
            chats,
            presences,
        })
    }

    #[cfg(test)]
    pub(crate) fn exec_sql_for_test(&self, sql: &str) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute_batch(sql)
            .map_err(|e| format!("test sql failed: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_migrates_legacy_json_and_persists() {
        let dir =
            std::env::temp_dir().join(format!("notelet-server-sqlite-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let legacy_json = dir.join("notelet-server-store.json");
        let db_path = dir.join("notelet-server.db");

        let mut notes = BTreeMap::new();
        notes.insert(
            "n1".to_string(),
            RemoteNote {
                id: "n1".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
                deleted: false,
                device_id: "win".to_string(),
                payload: json!({ "id": "n1", "title": "テスト" }),
                sync_seq: 0,
                version: 1,
            },
        );
        let initial = ServerStore {
            notes,
            ..ServerStore::default()
        };
        fs::write(
            &legacy_json,
            serde_json::to_string_pretty(&initial).unwrap(),
        )
        .unwrap();

        let db = SqliteStore::open(&db_path).unwrap();
        assert!(db.migrate_from_json_if_needed(&legacy_json).unwrap());
        assert!(!legacy_json.exists());
        assert!(dir
            .join("notelet-server-store.json.pre-sqlite.bak")
            .exists());

        let loaded = db.load_snapshot().unwrap();
        assert_eq!(loaded.notes.len(), 1);
        assert_eq!(loaded.notes["n1"].payload["title"], "テスト");
        assert!(loaded.notes["n1"].sync_seq > 0);
        assert_eq!(loaded.notes["n1"].version, 1);
        let fts_hits = db.search_notes_for_mcp("テスト", None, 10).unwrap();
        assert_eq!(fts_hits.len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v031_schema_backfills_version_chats_change_log_and_fts_without_mutating_payload() {
        let dir = std::env::temp_dir().join(format!(
            "notelet-server-v031-migrate-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("notelet-server.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE notes (
                     id TEXT PRIMARY KEY,
                     updated_at TEXT NOT NULL,
                     deleted INTEGER NOT NULL DEFAULT 0,
                     device_id TEXT NOT NULL DEFAULT '',
                     payload TEXT NOT NULL,
                     sync_seq INTEGER NOT NULL DEFAULT 0
                 );
                 CREATE TABLE chats (
                     id TEXT PRIMARY KEY,
                     kind TEXT NOT NULL,
                     updated_at TEXT NOT NULL,
                     deleted INTEGER NOT NULL DEFAULT 0,
                     payload TEXT NOT NULL
                 );
                 CREATE TABLE sync_meta (
                     key TEXT PRIMARY KEY,
                     value TEXT NOT NULL
                 );
                 INSERT INTO sync_meta (key, value) VALUES ('last_sync_seq', '3');
                 INSERT INTO notes (id, updated_at, deleted, device_id, payload, sync_seq) VALUES
                   ('n-a', '2026-01-02T00:00:00.000Z', 1, 'phone', '{\"title\":\"削除\"}', 1),
                   ('n-b', '2026-01-02T09:00:00+09:00', 0, 'pc', '{\"title\":\"国際関係論\",\"summary\":\"English budget review\",\"segments\":[{\"text\":\"hi\"}]}', 2),
                   ('n-c', '2026-01-02T00:00:00.500Z', 0, 'pc', '{\"title\":\"C\"}', 3);
                 INSERT INTO chats (id, kind, updated_at, deleted, payload) VALUES
                   ('c-1', 'main', '2026-01-03T00:00:00.000Z', 0, '{\"messages\":[{\"text\":\"hello\"}]}'),
                   ('c-2', 'popup', '2026-01-04T00:00:00.000Z', 1, '{\"messages\":[]}');",
            )
            .unwrap();
        }

        let db = SqliteStore::open(&db_path).unwrap();
        let snap = db.load_snapshot().unwrap();
        assert_eq!(snap.notes["n-a"].sync_seq, 1);
        assert_eq!(snap.notes["n-b"].sync_seq, 2);
        assert_eq!(snap.notes["n-c"].sync_seq, 3);
        assert_eq!(snap.notes["n-b"].version, 1);
        assert_eq!(snap.chats["c-1"].server_seq, 4);
        assert_eq!(snap.chats["c-2"].server_seq, 5);
        assert_eq!(snap.chats["c-1"].version, 1);
        assert_eq!(db.max_sync_seq().unwrap(), 5);

        // Existing payloads untouched
        assert_eq!(snap.notes["n-b"].updated_at, "2026-01-02T09:00:00+09:00");
        assert_eq!(snap.notes["n-b"].payload["title"], "国際関係論");
        assert_eq!(segment_count(&snap.notes["n-b"].payload), 1);

        // v2 pull from since_seq=0 returns all notes & chats immediately
        let out = db
            .apply_v2_sync(&V2SyncRequest {
                device_id: "d-mig".to_string(),
                device_name: "Test".to_string(),
                platform: "win".to_string(),
                app_version: "0.36.0".to_string(),
                since_seq: 0,
                limit: Some(100),
                changes: Vec::new(),
            })
            .unwrap();
        assert_eq!(out.response.changes.len(), 5);
        assert_eq!(out.response.latest_seq, 5);

        // FTS5 hits ASCII, LIKE fallback hits CJK substring; deleted note excluded
        let ascii_hits = db.search_notes_for_mcp("budget", None, 10).unwrap();
        assert_eq!(ascii_hits.len(), 1);
        assert_eq!(ascii_hits[0].id, "n-b");
        let cjk_hits = db.search_notes_for_mcp("関係", None, 10).unwrap();
        assert_eq!(cjk_hits.len(), 1);
        assert_eq!(cjk_hits[0].id, "n-b");
        assert!(db
            .search_notes_for_mcp("削除", None, 10)
            .unwrap()
            .is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v020_schema_backfills_sync_seq_without_mutating_existing_data() {
        let dir = std::env::temp_dir().join(format!(
            "notelet-server-v020-migrate-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("notelet-server.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE notes (
                     id TEXT PRIMARY KEY,
                     updated_at TEXT NOT NULL,
                     deleted INTEGER NOT NULL DEFAULT 0,
                     device_id TEXT NOT NULL DEFAULT '',
                     payload TEXT NOT NULL
                 );
                 INSERT INTO notes (id, updated_at, deleted, device_id, payload) VALUES
                   ('n-b', '2026-01-02T09:00:00+09:00', 0, 'pc', '{\"title\":\"B\",\"segments\":[{\"text\":\"hi\"}]}'),
                   ('n-a', '2026-01-02T00:00:00.000Z', 1, 'phone', '{\"title\":\"A\"}'),
                   ('n-c', '2026-01-02T00:00:00.500Z', 0, 'pc', '{\"title\":\"C\"}');",
            )
            .unwrap();
        }

        let db = SqliteStore::open(&db_path).unwrap();
        let snap = db.load_snapshot().unwrap();
        assert_eq!(snap.notes["n-a"].sync_seq, 1);
        assert_eq!(snap.notes["n-b"].sync_seq, 2);
        assert_eq!(snap.notes["n-c"].sync_seq, 3);
        assert_eq!(db.max_sync_seq().unwrap(), 3);

        assert_eq!(snap.notes["n-b"].updated_at, "2026-01-02T09:00:00+09:00");
        assert!(!snap.notes["n-b"].deleted);
        assert_eq!(snap.notes["n-b"].payload["title"], "B");
        assert_eq!(segment_count(&snap.notes["n-b"].payload), 1);
        assert_eq!(snap.notes["n-a"].updated_at, "2026-01-02T00:00:00.000Z");
        assert!(snap.notes["n-a"].deleted);
        assert_eq!(snap.notes["n-a"].payload["title"], "A");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn revision_pruning_keeps_latest_20_and_recent_before_delete() {
        let db = SqliteStore::open_in_memory().unwrap();
        let now = Utc::now();
        let old_ts = format_utc_millis(now - Duration::days(35));
        let recent_ts = format_utc_millis(now - Duration::days(5));

        {
            let mut conn = db.conn.lock().unwrap();
            let tx = conn.transaction().unwrap();
            tx.execute(
                "INSERT INTO note_revisions (note_id, sync_seq, updated_at, deleted, device_id, reason, replaced_at, payload)
                 VALUES ('n1', 1, ?1, 0, 'pc', 'before_delete', ?1, '{\"title\":\"old-del\"}')",
                params![old_ts],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO note_revisions (note_id, sync_seq, updated_at, deleted, device_id, reason, replaced_at, payload)
                 VALUES ('n1', 2, ?1, 0, 'pc', 'before_delete', ?1, '{\"title\":\"recent-del\"}')",
                params![recent_ts],
            )
            .unwrap();
            for i in 3..=24 {
                let ts = format_utc_millis(now - Duration::hours(100 - i));
                tx.execute(
                    "INSERT INTO note_revisions (note_id, sync_seq, updated_at, deleted, device_id, reason, replaced_at, payload)
                     VALUES ('n1', ?1, ?2, 0, 'pc', 'before_update', ?2, '{\"title\":\"upd\"}')",
                    params![i, ts],
                )
                .unwrap();
            }

            let existing = RemoteNote {
                id: "n1".to_string(),
                updated_at: format_utc_millis(now),
                deleted: false,
                device_id: "pc".to_string(),
                payload: json!({ "title": "current" }),
                sync_seq: 25,
                version: 1,
            };
            SqliteStore::archive_and_prune_revisions_in_tx(&tx, &existing, "before_update", now)
                .unwrap();
            tx.commit().unwrap();
        }

        let revs = db.list_revisions("n1").unwrap();
        assert_eq!(revs.len(), 21);
        let titles: Vec<&str> = revs.iter().map(|r| r.title.as_str()).collect();
        assert!(titles.contains(&"recent-del"));
        assert!(!titles.contains(&"old-del"));
    }

    #[test]
    fn sqlite_crud_round_trip_for_notes_chats_and_presence() {
        let dir =
            std::env::temp_dir().join(format!("notelet-server-crud-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("notelet-server.db");

        {
            let db = SqliteStore::open(&db_path).unwrap();
            db.quick_check().unwrap();
            let batch = db
                .apply_sync_notes(&[RemoteNote {
                    id: "n1".to_string(),
                    updated_at: "2026-01-01T00:00:00Z".to_string(),
                    deleted: false,
                    device_id: "pc".to_string(),
                    payload: json!({ "title": "first", "segments": [{ "text": "hello" }] }),
                    sync_seq: 0,
                    version: 1,
                }])
                .unwrap();
            assert_eq!(batch.accepted, vec!["n1"]);
            assert_eq!(batch.mutated[0].version, 1);

            let del_batch = db
                .apply_sync_notes(&[RemoteNote {
                    id: "n1".to_string(),
                    updated_at: "2026-01-02T00:00:00Z".to_string(),
                    deleted: true,
                    device_id: "pc".to_string(),
                    payload: json!({ "title": "first" }),
                    sync_seq: 0,
                    version: 1,
                }])
                .unwrap();
            assert_eq!(del_batch.accepted, vec!["n1"]);
            assert_eq!(del_batch.mutated[0].version, 2);

            let mutated_chats = db
                .apply_sync_chats_v1(&[RemoteChatRecord {
                    id: "c1".to_string(),
                    kind: "main".to_string(),
                    updated_at: "2026-01-01T00:00:00.000Z".to_string(),
                    deleted: false,
                    payload: json!({ "messages": [{ "text": "hi" }] }),
                    version: 1,
                    server_seq: 0,
                }])
                .unwrap();
            assert_eq!(mutated_chats.len(), 1);
            assert!(mutated_chats[0].server_seq > del_batch.mutated[0].sync_seq);

            db.upsert_presence(&PresenceInfo {
                note_id: "n1".to_string(),
                device_id: "d1".to_string(),
                device_name: "Phone".to_string(),
                heartbeat_at: "2026-01-01T00:00:00.000Z".to_string(),
            })
            .unwrap();
            db.upsert_presence(&PresenceInfo {
                note_id: "n2".to_string(),
                device_id: "d2".to_string(),
                device_name: "PC".to_string(),
                heartbeat_at: "2026-01-01T00:00:00.000Z".to_string(),
            })
            .unwrap();
            assert!(db.delete_presence_if_owner("n2", "d2").unwrap());
            db.wal_checkpoint_truncate().unwrap();
        }

        let reopened = SqliteStore::open(&db_path).unwrap();
        let snap = reopened.load_snapshot().unwrap();
        assert!(snap.notes["n1"].deleted);
        assert_eq!(snap.notes["n1"].version, 2);
        assert_eq!(snap.chats["c1"].payload["messages"][0]["text"], "hi");
        assert!(snap.presences.contains_key("n1"));
        assert!(!snap.presences.contains_key("n2"));

        assert!(reopened.delete_presence_if_owner("n1", "d1").unwrap());
        let snap2 = reopened.load_snapshot().unwrap();
        assert!(snap2.presences.is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn migrate_invalid_legacy_json_returns_error() {
        let dir = std::env::temp_dir().join(format!(
            "notelet-server-bad-json-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let legacy_json = dir.join("notelet-server-store.json");
        let db_path = dir.join("notelet-server.db");
        fs::write(&legacy_json, "{ not valid json").unwrap();

        let db = SqliteStore::open(&db_path).unwrap();
        assert!(db.migrate_from_json_if_needed(&legacy_json).is_err());
        assert!(legacy_json.exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_snapshot_keeps_corrupted_payload_row_and_propagates_sql_error() {
        let db = SqliteStore::open_in_memory().unwrap();
        db.exec_sql_for_test(
            "INSERT INTO notes (id, updated_at, deleted, device_id, payload, sync_seq, version) VALUES
             ('bad', '2026-01-01T00:00:00Z', 0, 'pc', '{broken-json', 1, 1),
             ('ok', '2026-01-02T00:00:00Z', 0, 'pc', '{\"title\":\"valid\"}', 2, 1);",
        )
        .unwrap();

        let snap = db.load_snapshot().unwrap();
        assert_eq!(snap.notes.len(), 2);
        assert_eq!(snap.notes["bad"].payload, Value::Null);
        assert_eq!(snap.notes["ok"].payload["title"], "valid");

        db.exec_sql_for_test("DROP TABLE chats;").unwrap();
        assert!(db.load_snapshot().is_err());
    }

    #[test]
    fn backup_if_due_creates_skips_rotates_and_preserves_manual_bak() {
        let dir =
            std::env::temp_dir().join(format!("notelet-server-backup-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("notelet-server.db");
        let backup_dir = dir.join("backups");
        fs::create_dir_all(&backup_dir).unwrap();

        let manual_bak = backup_dir.join("manual-keep.bak");
        fs::write(&manual_bak, b"manual").unwrap();

        let db = SqliteStore::open(&db_path).unwrap();
        db.apply_sync_chats_v1(&[RemoteChatRecord {
            id: "c1".to_string(),
            kind: "main".to_string(),
            updated_at: "2026-01-01T00:00:00.000Z".to_string(),
            deleted: false,
            payload: json!({ "ok": true }),
            version: 1,
            server_seq: 0,
        }])
        .unwrap();

        let first = db.backup_if_due(&backup_dir, 5, 12).unwrap();
        assert!(first.is_some());
        let first_path = first.unwrap();
        let backup_db = SqliteStore::open(&first_path).unwrap();
        backup_db.quick_check().unwrap();
        assert!(backup_db.load_snapshot().unwrap().chats.contains_key("c1"));
        drop(backup_db);

        assert!(db.backup_if_due(&backup_dir, 5, 12).unwrap().is_none());

        for _ in 0..6 {
            assert!(db.backup_if_due(&backup_dir, 5, 0).unwrap().is_some());
        }
        let auto_count = fs::read_dir(&backup_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .map(is_auto_backup_name)
                    .unwrap_or(false)
            })
            .count();
        assert_eq!(auto_count, 5);
        assert!(manual_bak.exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
