use crate::{
    compare_timestamps, format_utc_millis, normalize_utc, parse_rfc3339_utc, PresenceInfo,
    RemoteChatRecord, RemoteNote, ServerStore,
};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;

const SYNC_META_LAST_SEQ_KEY: &str = "last_sync_seq";
const MAX_REVISIONS_PER_NOTE: usize = 20;
const DELETE_REVISION_RETENTION_DAYS: i64 = 30;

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

#[derive(Debug, Default)]
pub struct SyncBatchResult {
    pub accepted: Vec<String>,
    pub conflicts: Vec<NoteConflict>,
    pub failed: Vec<NoteFailure>,
    pub mutated: Vec<RemoteNote>,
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
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS notes (
                 id TEXT PRIMARY KEY,
                 updated_at TEXT NOT NULL,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 device_id TEXT NOT NULL DEFAULT '',
                 payload TEXT NOT NULL,
                 sync_seq INTEGER NOT NULL DEFAULT 0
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
                 payload TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS presences (
                 note_id TEXT PRIMARY KEY,
                 device_id TEXT NOT NULL,
                 device_name TEXT NOT NULL,
                 heartbeat_at TEXT NOT NULL
             );",
        )
        .map_err(|e| format!("SQLiteスキーマ初期化失敗: {e}"))?;

        let has_sync_seq = {
            let mut stmt = conn
                .prepare("PRAGMA table_info(notes)")
                .map_err(|e| format!("notesテーブル情報取得失敗: {e}"))?;
            let cols = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|e| format!("notesカラム確認失敗: {e}"))?;
            let mut found = false;
            for col in cols {
                if col.map_err(|e| format!("notesカラム読込失敗: {e}"))? == "sync_seq" {
                    found = true;
                    break;
                }
            }
            found
        };

        if !has_sync_seq {
            conn.execute(
                "ALTER TABLE notes ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .map_err(|e| format!("sync_seqカラム追加失敗: {e}"))?;
        }

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_notes_sync_seq ON notes(sync_seq)",
            [],
        )
        .map_err(|e| format!("idx_notes_sync_seq作成失敗: {e}"))?;

        let tx = conn
            .transaction()
            .map_err(|e| format!("バックフィルTX開始失敗: {e}"))?;
        Self::backfill_sync_seq_in_tx(&tx)?;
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
            .map_err(|e| format!("MAX(sync_seq)取得失敗: {e}"))?;
        Ok(meta_seq.max(max_note_seq))
    }

    fn write_last_sync_seq_in_tx(tx: &Transaction<'_>, seq: i64) -> Result<(), String> {
        tx.execute(
            "INSERT OR REPLACE INTO sync_meta (key, value) VALUES (?1, ?2)",
            params![SYNC_META_LAST_SEQ_KEY, seq.to_string()],
        )
        .map_err(|e| format!("last_sync_seq保存失敗: {e}"))?;
        Ok(())
    }

    fn backfill_sync_seq_in_tx(tx: &Transaction<'_>) -> Result<(), String> {
        let mut next_seq = Self::read_last_sync_seq_in_tx(tx)?;
        let mut pending: Vec<(String, String)> = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT id, updated_at FROM notes WHERE sync_seq = 0")
                .map_err(|e| format!("sync_seq=0行取得失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
                .map_err(|e| format!("sync_seq=0行読込失敗: {e}"))?;
            for row in rows {
                pending.push(row.map_err(|e| format!("sync_seq=0行パース失敗: {e}"))?);
            }
        }

        if !pending.is_empty() {
            pending.sort_by(|a, b| compare_timestamps(&a.1, &b.1).then_with(|| a.0.cmp(&b.0)));
            for (id, _) in pending {
                next_seq += 1;
                tx.execute(
                    "UPDATE notes SET sync_seq = ?1 WHERE id = ?2",
                    params![next_seq, id],
                )
                .map_err(|e| format!("sync_seqバックフィル更新失敗: {e}"))?;
            }
        }

        Self::write_last_sync_seq_in_tx(tx, next_seq)?;
        Ok(())
    }

    fn load_note_in_tx(tx: &Transaction<'_>, id: &str) -> Result<Option<RemoteNote>, String> {
        tx.query_row(
            "SELECT id, updated_at, deleted, device_id, payload, sync_seq FROM notes WHERE id = ?1",
            params![id],
            |row| {
                let payload_str: String = row.get(4)?;
                let payload: Value = serde_json::from_str(&payload_str).unwrap_or(Value::Null);
                Ok(RemoteNote {
                    id: row.get(0)?,
                    updated_at: row.get(1)?,
                    deleted: row.get::<_, i32>(2)? != 0,
                    device_id: row.get(3)?,
                    payload,
                    sync_seq: row.get(5)?,
                })
            },
        )
        .optional()
        .map_err(|e| format!("ノート読込失敗: {e}"))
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

    fn apply_note_mutation_in_tx(
        tx: &Transaction<'_>,
        incoming: RemoteNote,
        forced_reason: Option<&str>,
        force_allow_clear: bool,
    ) -> Result<(NoteMutationOutcome, bool), String> {
        let norm_incoming_ts = normalize_utc(&incoming.updated_at);
        let (cleaned_payload, flag_allow_clear) = extract_and_strip_allow_clear(incoming.payload);
        let allow_clear = force_allow_clear || flag_allow_clear;
        let existing = Self::load_note_in_tx(tx, &incoming.id)?;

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

                    let reason = forced_reason.unwrap_or(if incoming.deleted && !existing.deleted {
                        "before_delete"
                    } else {
                        "before_update"
                    });
                    Self::archive_and_prune_revisions_in_tx(tx, &existing, reason, Utc::now())?;
                }
            }
        }

        let next_seq = Self::read_last_sync_seq_in_tx(tx)? + 1;
        let payload_str = serde_json::to_string(&cleaned_payload)
            .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
        tx.execute(
            "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload, sync_seq)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                incoming.id,
                norm_incoming_ts,
                i32::from(incoming.deleted),
                incoming.device_id,
                payload_str,
                next_seq
            ],
        )
        .map_err(|e| format!("ノート保存失敗: {e}"))?;
        Self::write_last_sync_seq_in_tx(tx, next_seq)?;

        let stored = RemoteNote {
            id: incoming.id,
            updated_at: norm_incoming_ts,
            deleted: incoming.deleted,
            device_id: incoming.device_id,
            payload: cleaned_payload,
            sync_seq: next_seq,
        };
        Ok((NoteMutationOutcome::Accepted(stored), true))
    }

    pub fn apply_sync_notes(&self, incoming_notes: &[RemoteNote]) -> Result<SyncBatchResult, String> {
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

    pub fn mutate_active_note<F>(
        &self,
        note_id: &str,
        reason: &str,
        force_allow_clear: bool,
        mutator: F,
    ) -> Result<Option<NoteMutationOutcome>, String>
    where
        F: FnOnce(&RemoteNote, String) -> RemoteNote,
    {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let Some(existing) = Self::load_note_in_tx(&tx, note_id)?.filter(|n| !n.deleted) else {
            return Ok(None);
        };
        let next_ts = next_timestamp_after(Some(&existing.updated_at));
        let updated = mutator(&existing, next_ts);
        let (outcome, _) =
            Self::apply_note_mutation_in_tx(&tx, updated, Some(reason), force_allow_clear)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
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
                let payload_str: String = row.get(7)?;
                let payload: Value = serde_json::from_str(&payload_str).unwrap_or(Value::Null);
                let title = payload
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                Ok(NoteRevisionMeta {
                    rev_id: row.get(0)?,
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

    pub fn restore_revision(&self, note_id: &str, rev_id: i64) -> Result<Option<RemoteNote>, String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        let rev: Option<NoteRevisionRecord> = tx
            .query_row(
                "SELECT note_id, device_id, payload
                 FROM note_revisions
                 WHERE note_id = ?1 AND rev_id = ?2",
                params![note_id, rev_id],
                |row| {
                    let payload_str: String = row.get(2)?;
                    let payload: Value = serde_json::from_str(&payload_str).unwrap_or(Value::Null);
                    Ok(NoteRevisionRecord {
                        note_id: row.get(0)?,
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
        let seq = Self::read_last_sync_seq_in_tx(&tx)?;
        Ok(seq)
    }

    #[cfg(test)]
    pub fn seed_notes_for_test(&self, notes: &[RemoteNote]) -> Result<(), String> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for note in notes {
            let payload_str = serde_json::to_string(&note.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload, sync_seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    note.id,
                    note.updated_at,
                    i32::from(note.deleted),
                    note.device_id,
                    payload_str,
                    note.sync_seq
                ],
            )
            .map_err(|e| format!("ノート保存失敗: {e}"))?;
        }
        Self::backfill_sync_seq_in_tx(&tx)?;
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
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

        let raw = fs::read_to_string(legacy_json_path)
            .map_err(|e| format!("旧JSON読込失敗: {e}"))?;
        let legacy: ServerStore = serde_json::from_str(&raw)
            .map_err(|e| format!("旧JSONパース失敗: {e}"))?;

        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for note in legacy.notes.values() {
            let payload_str = serde_json::to_string(&note.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload, sync_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![note.id, note.updated_at, i32::from(note.deleted), note.device_id, payload_str, note.sync_seq],
            )
            .map_err(|e| format!("ノート移行失敗: {e}"))?;
        }
        Self::backfill_sync_seq_in_tx(&tx)?;
        for chat in legacy.chats.values() {
            let payload_str = serde_json::to_string(&chat.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO chats (id, kind, updated_at, deleted, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![chat.id, chat.kind, chat.updated_at, i32::from(chat.deleted), payload_str],
            )
            .map_err(|e| format!("チャット移行失敗: {e}"))?;
        }
        for p in legacy.presences.values() {
            tx.execute(
                "INSERT OR REPLACE INTO presences (note_id, device_id, device_name, heartbeat_at) VALUES (?1, ?2, ?3, ?4)",
                params![p.note_id, p.device_id, p.device_name, p.heartbeat_at],
            )
            .map_err(|e| format!("プレゼンス移行失敗: {e}"))?;
        }
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;

        let bak = legacy_json_path.with_extension("json.pre-sqlite.bak");
        let _ = fs::rename(legacy_json_path, bak);
        Ok(true)
    }

    pub fn load_snapshot(&self) -> Result<ServerStore, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut notes = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT id, updated_at, deleted, device_id, payload, sync_seq FROM notes")
                .map_err(|e| format!("notesクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    let payload_str: String = row.get(4)?;
                    let payload: Value = serde_json::from_str(&payload_str).unwrap_or(Value::Null);
                    Ok(RemoteNote {
                        id: row.get(0)?,
                        updated_at: row.get(1)?,
                        deleted: row.get::<_, i32>(2)? != 0,
                        device_id: row.get(3)?,
                        payload,
                        sync_seq: row.get(5)?,
                    })
                })
                .map_err(|e| format!("notes読込失敗: {e}"))?;
            for r in rows.flatten() {
                notes.insert(r.id.clone(), r);
            }
        }

        let mut chats = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare("SELECT id, kind, updated_at, deleted, payload FROM chats")
                .map_err(|e| format!("chatsクエリ失敗: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    let payload_str: String = row.get(4)?;
                    let payload: Value = serde_json::from_str(&payload_str).unwrap_or(Value::Null);
                    Ok(RemoteChatRecord {
                        id: row.get(0)?,
                        kind: row.get(1)?,
                        updated_at: row.get(2)?,
                        deleted: row.get::<_, i32>(3)? != 0,
                        payload,
                    })
                })
                .map_err(|e| format!("chats読込失敗: {e}"))?;
            for r in rows.flatten() {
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
            for r in rows.flatten() {
                presences.insert(r.note_id.clone(), r);
            }
        }

        Ok(ServerStore {
            notes,
            chats,
            presences,
        })
    }

    pub fn upsert_chats(&self, chats: &[RemoteChatRecord]) -> Result<(), String> {
        if chats.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for chat in chats {
            let payload_str = serde_json::to_string(&chat.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO chats (id, kind, updated_at, deleted, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![chat.id, chat.kind, chat.updated_at, i32::from(chat.deleted), payload_str],
            )
            .map_err(|e| format!("チャット保存失敗: {e}"))?;
        }
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
    }

    pub fn upsert_presence(&self, p: &PresenceInfo) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO presences (note_id, device_id, device_name, heartbeat_at) VALUES (?1, ?2, ?3, ?4)",
            params![p.note_id, p.device_id, p.device_name, p.heartbeat_at],
        )
        .map_err(|e| format!("プレゼンス保存失敗: {e}"))?;
        Ok(())
    }

    pub fn delete_presence(&self, note_id: &str) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute("DELETE FROM presences WHERE note_id = ?1", params![note_id])
            .map_err(|e| format!("プレゼンス削除失敗: {e}"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sqlite_migrates_legacy_json_and_persists() {
        let dir = std::env::temp_dir().join(format!("notelet-server-sqlite-test-{}", std::process::id()));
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
            },
        );
        let initial = ServerStore {
            notes,
            ..ServerStore::default()
        };
        fs::write(&legacy_json, serde_json::to_string_pretty(&initial).unwrap()).unwrap();

        let db = SqliteStore::open(&db_path).unwrap();
        assert!(db.migrate_from_json_if_needed(&legacy_json).unwrap());
        assert!(!legacy_json.exists());
        assert!(dir.join("notelet-server-store.json.pre-sqlite.bak").exists());

        let loaded = db.load_snapshot().unwrap();
        assert_eq!(loaded.notes.len(), 1);
        assert_eq!(loaded.notes["n1"].payload["title"], "テスト");
        assert!(loaded.notes["n1"].sync_seq > 0);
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

        // Existing updated_at, deleted, and payload must remain untouched.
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
            // Insert 22 older revisions: 1 expired before_delete, 1 recent before_delete, 20 old before_update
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
            };
            SqliteStore::archive_and_prune_revisions_in_tx(&tx, &existing, "before_update", now)
                .unwrap();
            tx.commit().unwrap();
        }

        let revs = db.list_revisions("n1").unwrap();
        assert_eq!(revs.len(), 21); // latest 20 + 1 recent before_delete (<30d)
        let titles: Vec<&str> = revs.iter().map(|r| r.title.as_str()).collect();
        assert!(titles.contains(&"recent-del"));
        assert!(!titles.contains(&"old-del"));
    }
}
