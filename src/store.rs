use crate::{PresenceInfo, RemoteChatRecord, RemoteNote, ServerStore};
use rusqlite::{params, Connection};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;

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

    fn init_conn(conn: Connection) -> Result<Self, String> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS notes (
                 id TEXT PRIMARY KEY,
                 updated_at TEXT NOT NULL,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 device_id TEXT NOT NULL DEFAULT '',
                 payload TEXT NOT NULL
             );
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
        Ok(Self {
            conn: Mutex::new(conn),
        })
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
                "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![note.id, note.updated_at, i32::from(note.deleted), note.device_id, payload_str],
            )
            .map_err(|e| format!("ノート移行失敗: {e}"))?;
        }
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
                .prepare("SELECT id, updated_at, deleted, device_id, payload FROM notes")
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

    pub fn upsert_notes(&self, notes: &[RemoteNote]) -> Result<(), String> {
        if notes.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().map_err(|e| format!("TX開始失敗: {e}"))?;
        for note in notes {
            let payload_str = serde_json::to_string(&note.payload)
                .map_err(|e| format!("payloadシリアライズ失敗: {e}"))?;
            tx.execute(
                "INSERT OR REPLACE INTO notes (id, updated_at, deleted, device_id, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![note.id, note.updated_at, i32::from(note.deleted), note.device_id, payload_str],
            )
            .map_err(|e| format!("ノート保存失敗: {e}"))?;
        }
        tx.commit().map_err(|e| format!("TXコミット失敗: {e}"))?;
        Ok(())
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
        let _ = fs::remove_dir_all(&dir);
    }
}
