use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{cmp::Ordering, collections::BTreeMap};

pub const DEFAULT_PRESENCE_TTL_SECS: i64 = 120;
pub const MAX_BODY_LIMIT_BYTES: usize = 72 * 1024 * 1024;
pub const AUTO_BACKUP_KEEP: usize = 5;
pub const AUTO_BACKUP_INTERVAL_HOURS: u64 = 12;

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
    #[serde(default = "default_version_one")]
    pub version: i64,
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
    #[serde(default = "default_version_one")]
    pub version: i64,
    #[serde(default)]
    pub server_seq: i64,
}

fn default_version_one() -> i64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceInfo {
    pub note_id: String,
    pub device_id: String,
    pub device_name: String,
    pub heartbeat_at: String,
}

/// Legacy store snapshot retained for JSON migration and test seeding only.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServerStore {
    pub notes: BTreeMap<String, RemoteNote>,
    pub chats: BTreeMap<String, RemoteChatRecord>,
    pub presences: BTreeMap<String, PresenceInfo>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityType {
    Note,
    Chat,
    Folder,
    Recipe,
    Dictionary,
}

impl EntityType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Note => "note",
            Self::Chat => "chat",
            Self::Folder => "folder",
            Self::Recipe => "recipe",
            Self::Dictionary => "dictionary",
        }
    }

    pub fn from_db_str(raw: &str) -> Option<Self> {
        match raw {
            "note" => Some(Self::Note),
            "chat" => Some(Self::Chat),
            "folder" => Some(Self::Folder),
            "recipe" => Some(Self::Recipe),
            "dictionary" => Some(Self::Dictionary),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EntityCounts {
    pub note: i64,
    pub chat: i64,
    pub folder: i64,
    pub recipe: i64,
    pub dictionary: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct V2HandshakeResponse {
    pub protocol_version: u32,
    pub server_version: String,
    pub server_time: String,
    pub latest_seq: i64,
    pub auth_required: bool,
    pub features: Vec<&'static str>,
    pub entity_counts: EntityCounts,
}

#[derive(Debug, Clone, Deserialize)]
pub struct V2SyncRequest {
    #[serde(default)]
    pub device_id: String,
    #[serde(default)]
    pub device_name: String,
    #[serde(default)]
    pub platform: String,
    #[serde(default)]
    pub app_version: String,
    #[serde(default)]
    pub since_seq: i64,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub changes: Vec<V2ChangeInput>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct V2ChangeInput {
    pub entity_type: EntityType,
    pub id: String,
    #[serde(default)]
    pub base_version: Option<i64>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct V2AcceptedItem {
    pub entity_type: EntityType,
    pub id: String,
    pub version: i64,
    pub server_seq: i64,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct V2ConflictItem {
    pub entity_type: EntityType,
    pub id: String,
    pub reason: String,
    pub server_version: i64,
    pub server_seq: i64,
    pub deleted: bool,
    pub updated_at: String,
    pub device_id: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct V2FailedItem {
    pub entity_type: EntityType,
    pub id: String,
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct V2ChangeItem {
    pub server_seq: i64,
    pub entity_type: EntityType,
    pub id: String,
    pub version: i64,
    pub deleted: bool,
    pub updated_at: String,
    pub device_id: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct V2SyncResponse {
    pub protocol_version: u32,
    pub server_time: String,
    pub latest_seq: i64,
    pub next_seq: i64,
    pub has_more: bool,
    pub accepted: Vec<V2AcceptedItem>,
    pub conflicts: Vec<V2ConflictItem>,
    pub failed: Vec<V2FailedItem>,
    pub changes: Vec<V2ChangeItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceInfo {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub app_version: String,
    pub last_seen_at: String,
    pub last_seq: i64,
}

#[derive(Debug, Clone)]
pub enum SseMessage {
    Change {
        latest_seq: i64,
        entity_type: String,
        entity_id: String,
        version: i64,
        deleted: bool,
    },
    Presence {
        action: String,
        note_id: String,
        device_id: String,
        device_name: String,
        heartbeat_at: String,
    },
}

impl SseMessage {
    pub fn change_from_note(note: &RemoteNote) -> Self {
        Self::Change {
            latest_seq: note.sync_seq,
            entity_type: EntityType::Note.as_str().to_string(),
            entity_id: note.id.clone(),
            version: note.version.max(1),
            deleted: note.deleted,
        }
    }

    pub fn change_from_chat(chat: &RemoteChatRecord) -> Self {
        Self::Change {
            latest_seq: chat.server_seq,
            entity_type: EntityType::Chat.as_str().to_string(),
            entity_id: chat.id.clone(),
            version: chat.version.max(1),
            deleted: chat.deleted,
        }
    }

    pub fn event_name(&self) -> &'static str {
        match self {
            Self::Change { .. } => "change",
            Self::Presence { .. } => "presence",
        }
    }

    pub fn to_json_string(&self) -> String {
        let val = match self {
            Self::Change {
                latest_seq,
                entity_type,
                entity_id,
                version,
                deleted,
            } => json!({
                "latest_seq": latest_seq,
                "entity_type": entity_type,
                "entity_id": entity_id,
                "version": version,
                "deleted": deleted,
            }),
            Self::Presence {
                action,
                note_id,
                device_id,
                device_name,
                heartbeat_at,
            } => json!({
                "action": action,
                "note_id": note_id,
                "device_id": device_id,
                "device_name": device_name,
                "heartbeat_at": heartbeat_at,
            }),
        };
        val.to_string()
    }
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

pub(crate) fn strip_html_to_plain_text(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    if !raw.contains('<') && !raw.contains('&') {
        return raw.to_string();
    }
    let mut out = raw.to_string();
    for (from, to) in [
        ("<br>", "\n"),
        ("<br/>", "\n"),
        ("<br />", "\n"),
        ("</p>", "\n"),
        ("</div>", "\n"),
        ("</li>", "\n"),
    ] {
        out = out.replace(from, to);
    }
    let mut plain = String::new();
    let mut in_tag = false;
    for ch in out.chars() {
        if ch == '<' {
            in_tag = true;
            continue;
        }
        if ch == '>' {
            in_tag = false;
            continue;
        }
        if !in_tag {
            plain.push(ch);
        }
    }
    for (from, to) in [
        ("&nbsp;", " "),
        ("&lt;", "<"),
        ("&gt;", ">"),
        ("&quot;", "\""),
        ("&#39;", "'"),
        ("&amp;", "&"),
    ] {
        plain = plain.replace(from, to);
    }
    while plain.contains("\n\n\n") {
        plain = plain.replace("\n\n\n", "\n\n");
    }
    plain.trim().to_string()
}
