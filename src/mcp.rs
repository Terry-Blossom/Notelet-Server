use crate::{store::NoteMutationOutcome, AppState, RemoteChatRecord, RemoteNote, ServerStore};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Map, Value};
use std::sync::Arc;

const PROTOCOL_VERSION: &str = "2024-11-05";

pub async fn handle_mcp(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Response, (StatusCode, Json<Value>)> {
    state.check_auth(&headers)?;

  let id = body.get("id").cloned();
    if id.is_none() || id == Some(Value::Null) {
        return Ok(StatusCode::ACCEPTED.into_response());
    }

    let method = body
        .get("method")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let params = body.get("params").cloned().unwrap_or(Value::Null);

    let id = id.expect("id is present for requests");
    let resp = dispatch(method, &params, id, &state);
    Ok(Json(resp).into_response())
}

fn dispatch(method: &str, params: &Value, id: Value, state: &Arc<AppState>) -> Value {
    let result = match method {
        "initialize" => Ok(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {
                "tools": {},
                "resources": {},
            },
            "serverInfo": {
                "name": "notelet-server-mcp",
                "version": env!("CARGO_PKG_VERSION"),
            },
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tool_definitions() })),
        "tools/call" => handle_tools_call(params, state),
        "resources/list" => {
            let guard = state.store_lock();
            Ok(json!({ "resources": list_resources(&guard) }))
        }
        "resources/read" => {
            let guard = state.store_lock();
            handle_resources_read(params, &guard)
        }
        _ => Err(json!({
            "code": -32601,
            "message": format!("Method not found: {method}"),
        })),
    };

    match result {
        Ok(result) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        }),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": error,
        }),
    }
}

fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "list_recent_notes",
            "description": "Notelet の最新ノート一覧を取得します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "limit": { "type": "number", "description": "取得件数（既定 20）" },
                    "folder_id": { "type": "string", "description": "フォルダIDで絞り込む場合に指定" },
                    "folder": { "type": "string", "description": "フォルダIDで絞り込む場合に指定（folder_id の別名）" },
                },
            },
        }),
        json!({
            "name": "search_notes",
            "description": "タイトル・要約・メモ・タグ・決定事項・アクション項目・文字起こしからキーワードでノートを検索します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "検索キーワード" },
                    "limit": { "type": "number", "description": "最大返却件数（既定 10）" },
                    "folder_id": { "type": "string", "description": "フォルダIDで絞り込む場合に指定" },
                    "folder": { "type": "string", "description": "フォルダIDで絞り込む場合に指定（folder_id の別名）" },
                },
                "required": ["query"],
            },
        }),
        json!({
            "name": "get_note",
            "description": "指定した ID のノートの詳細（要約・決定事項・アクション項目・文字起こし）を取得します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "note_id": { "type": "string", "description": "ノート ID" },
                    "id": { "type": "string", "description": "ノート ID（note_id の別名）" },
                },
                "required": ["note_id"],
            },
        }),
        json!({
            "name": "list_folders",
            "description": "ノートフォルダ一覧を取得します。",
            "inputSchema": { "type": "object", "properties": {} },
        }),
        json!({
            "name": "list_recent_chats",
            "description": "同期済みのチャット履歴一覧を取得します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "limit": { "type": "number", "description": "取得件数（既定 20）" },
                    "kind": { "type": "string", "description": "チャット種別で絞り込む場合に指定" },
                },
            },
        }),
        json!({
            "name": "search_chats",
            "description": "同期済みのチャット履歴をキーワード検索します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "検索キーワード" },
                    "limit": { "type": "number", "description": "最大返却件数（既定 10）" },
                },
                "required": ["query"],
            },
        }),
        json!({
            "name": "append_note_memo",
            "description": "指定したノートの手入力メモ（manual_notes）にテキストを追記します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "note_id": { "type": "string", "description": "ノート ID" },
                    "memo": { "type": "string", "description": "追記するメモテキスト" },
                },
                "required": ["note_id", "memo"],
            },
        }),
        json!({
            "name": "update_note_tags",
            "description": "指定したノートのタグ一覧を更新します。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "note_id": { "type": "string", "description": "ノート ID" },
                    "tags": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "設定するタグ配列"
                    },
                },
                "required": ["note_id", "tags"],
            },
        }),
    ]
}

fn handle_tools_call(params: &Value, state: &Arc<AppState>) -> Result<Value, Value> {
    let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let args = params
        .get("arguments")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();

    match tool_name {
        "list_recent_notes" => {
            let limit = clamp_limit(arg_number(&args, "limit"), 20);
            let folder = arg_folder(&args);
            let store = state.store_lock();
            let notes = active_notes_sorted(&store);
            let filtered: Vec<&Value> = notes
                .iter()
                .map(|(_, p)| p)
                .filter(|p| folder_matches(p, folder.as_deref()))
                .take(limit)
                .collect();
            let items: Vec<Value> = filtered.iter().map(|p| note_list_item(p)).collect();
            Ok(tool_text_result(&serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into())))
        }
        "search_notes" => {
            let q = args
                .get("query")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_lowercase();
            let limit = clamp_limit(arg_number(&args, "limit"), 10);
            let folder = arg_folder(&args);
            let store = state.store_lock();
            let matches: Vec<Value> = active_notes_sorted(&store)
                .iter()
                .map(|(_, p)| p)
                .filter(|p| folder_matches(p, folder.as_deref()))
                .filter(|p| search_matches(p, &q))
                .take(limit)
                .map(|p| {
                    let summary = str_field(p, "summary");
                    json!({
                        "id": str_field(p, "id"),
                        "title": str_field(p, "title"),
                        "created_at": str_field(p, "created_at"),
                        "summary_preview": summary.chars().take(300).collect::<String>(),
                    })
                })
                .collect();
            Ok(tool_text_result(&serde_json::to_string_pretty(&matches).unwrap_or_else(|_| "[]".into())))
        }
        "get_note" => {
            let note_id = arg_note_id(&args).unwrap_or_default();
            let store = state.store_lock();
            let Some(payload) = find_note_payload(&store, &note_id) else {
                return Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": format!("ノートが見つかりません: {note_id}") }],
                }));
            };
            Ok(tool_text_result(&format_note_full(&payload)))
        }
        "list_folders" => {
            let store = state.store_lock();
            let folders = collect_folders(&store);
            Ok(tool_text_result(&serde_json::to_string_pretty(&folders).unwrap_or_else(|_| "[]".into())))
        }
        "list_recent_chats" => {
            let limit = clamp_limit(arg_number(&args, "limit"), 20);
            let kind_filter = args
                .get("kind")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let store = state.store_lock();
            let items: Vec<Value> = active_chats_sorted(&store)
                .into_iter()
                .filter(|c| kind_filter.as_deref().map(|k| c.kind == k).unwrap_or(true))
                .take(limit)
                .map(|c| {
                    json!({
                        "id": c.id,
                        "kind": c.kind,
                        "updated_at": c.updated_at,
                        "payload": c.payload,
                    })
                })
                .collect();
            Ok(tool_text_result(&serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into())))
        }
        "search_chats" => {
            let q = args
                .get("query")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_lowercase();
            let limit = clamp_limit(arg_number(&args, "limit"), 10);
            let store = state.store_lock();
            let matches: Vec<Value> = active_chats_sorted(&store)
                .into_iter()
                .filter(|c| {
                    if q.is_empty() {
                        return true;
                    }
                    let hay = format!("{} {} {}", c.id, c.kind, c.payload).to_lowercase();
                    hay.contains(&q)
                })
                .take(limit)
                .map(|c| {
                    json!({
                        "id": c.id,
                        "kind": c.kind,
                        "updated_at": c.updated_at,
                        "payload": c.payload,
                    })
                })
                .collect();
            Ok(tool_text_result(&serde_json::to_string_pretty(&matches).unwrap_or_else(|_| "[]".into())))
        }
        "append_note_memo" => {
            let note_id = arg_note_id(&args).unwrap_or_default();
            let memo = args
                .get("memo")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            if memo.is_empty() {
                return Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": "memo は空にできません。" }],
                }));
            }
            let outcome = state.mutate_active_note(&note_id, "before_update", false, |existing, next_ts| {
                let mut updated = existing.clone();
                let prev = updated
                    .payload
                    .get("manual_notes")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim_end();
                let next_memo = if prev.is_empty() {
                    memo.clone()
                } else {
                    format!("{prev}\n{memo}")
                };
                if let Some(obj) = updated.payload.as_object_mut() {
                    obj.insert("manual_notes".to_string(), Value::String(next_memo));
                }
                updated.updated_at = next_ts;
                updated
            });
            match outcome {
                Ok(Some(NoteMutationOutcome::Accepted(stored))) => Ok(tool_text_result(&format!(
                    "ノート {} のメモを更新しました。",
                    stored.id
                ))),
                Ok(Some(NoteMutationOutcome::Conflict(conflict))) => Err(json!({
                    "code": -32603,
                    "message": format!("更新が競合しました: {}", conflict.reason),
                })),
                Ok(None) => Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": format!("ノートが見つかりません: {note_id}") }],
                })),
                Err(e) => Err(json!({ "code": -32603, "message": e })),
            }
        }
        "update_note_tags" => {
            let note_id = arg_note_id(&args).unwrap_or_default();
            let tags: Vec<String> = args
                .get("tags")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let outcome = state.mutate_active_note(&note_id, "before_update", false, |existing, next_ts| {
                let mut updated = existing.clone();
                if let Some(obj) = updated.payload.as_object_mut() {
                    obj.insert(
                        "tags".to_string(),
                        Value::Array(tags.iter().cloned().map(Value::String).collect()),
                    );
                }
                updated.updated_at = next_ts;
                updated
            });
            match outcome {
                Ok(Some(NoteMutationOutcome::Accepted(stored))) => Ok(tool_text_result(&format!(
                    "ノート {} のタグを更新しました: {}",
                    stored.id,
                    tags.join(", ")
                ))),
                Ok(Some(NoteMutationOutcome::Conflict(conflict))) => Err(json!({
                    "code": -32603,
                    "message": format!("更新が競合しました: {}", conflict.reason),
                })),
                Ok(None) => Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": format!("ノートが見つかりません: {note_id}") }],
                })),
                Err(e) => Err(json!({ "code": -32603, "message": e })),
            }
        }
        _ => Err(json!({
            "code": -32601,
            "message": format!("Unknown tool: {tool_name}"),
        })),
    }
}

fn handle_resources_read(params: &Value, store: &ServerStore) -> Result<Value, Value> {
    let uri = params.get("uri").and_then(|v| v.as_str()).unwrap_or("");
    let note_id = uri.strip_prefix("notelet://note/").unwrap_or("");
    let Some(payload) = find_note_payload(store, note_id) else {
        return Err(json!({
            "code": -32002,
            "message": format!("Resource not found: {uri}"),
        }));
    };
    Ok(json!({
        "contents": [{
            "uri": uri,
            "mimeType": "text/markdown",
            "text": format_note_full(&payload),
        }],
    }))
}

fn list_resources(store: &ServerStore) -> Vec<Value> {
    active_notes_sorted(store)
        .into_iter()
        .take(50)
        .map(|(_, p)| {
            let id = str_field(&p, "id");
            let title = str_field(&p, "title");
            json!({
                "uri": format!("notelet://note/{id}"),
                "name": if title.is_empty() { "無題のノート" } else { title.as_str() },
                "mimeType": "text/markdown",
            })
        })
        .collect()
}

fn tool_text_result(text: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": text }],
    })
}

fn active_chats_sorted(store: &ServerStore) -> Vec<RemoteChatRecord> {
    let mut items: Vec<RemoteChatRecord> = store
        .chats
        .values()
        .filter(|c| !c.deleted)
        .cloned()
        .collect();
    items.sort_by(|a, b| b.updated_at.cmp(&a.updated_at).then_with(|| a.id.cmp(&b.id)));
    items
}

fn active_notes_sorted(store: &ServerStore) -> Vec<(RemoteNote, Value)> {
    let mut items: Vec<(RemoteNote, Value)> = store
        .notes
        .values()
        .filter(|n| !n.deleted)
        .map(|n| (n.clone(), n.payload.clone()))
        .collect();
    items.sort_by(|a, b| {
        let ka = sort_key(&a.1, &a.0.updated_at);
        let kb = sort_key(&b.1, &b.0.updated_at);
        kb.cmp(&ka)
    });
    items
}

fn sort_key(payload: &Value, updated_at: &str) -> String {
    let created = str_field(payload, "created_at");
    if !created.is_empty() {
        created
    } else {
        updated_at.to_string()
    }
}

fn find_note_payload(store: &ServerStore, note_id: &str) -> Option<Value> {
    store.notes.get(note_id).filter(|n| !n.deleted).map(|n| n.payload.clone())
}

fn arg_number(args: &Map<String, Value>, key: &str) -> Option<f64> {
    args.get(key).and_then(|v| v.as_f64())
}

fn arg_folder(args: &Map<String, Value>) -> Option<String> {
    args.get("folder_id")
        .or_else(|| args.get("folder"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn arg_note_id(args: &Map<String, Value>) -> Option<String> {
    args.get("note_id")
        .or_else(|| args.get("id"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn folder_matches(payload: &Value, folder: Option<&str>) -> bool {
    let Some(folder) = folder else {
        return true;
    };
    str_field(payload, "folder_id") == folder
}

fn clamp_limit(value: Option<f64>, fallback: usize) -> usize {
    let n = value.unwrap_or(fallback as f64);
    if !n.is_finite() || n <= 0.0 {
        return fallback;
    }
    (n.floor() as usize).clamp(1, 100)
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string()
}

fn search_matches(payload: &Value, q: &str) -> bool {
    if q.is_empty() {
        return true;
    }
    let mut haystack = String::new();
    haystack.push_str(&str_field(payload, "title"));
    haystack.push('\n');
    haystack.push_str(&str_field(payload, "summary"));
    haystack.push('\n');
    haystack.push_str(&strip_html_to_plain_text(&str_field(payload, "manual_notes")));
    for tag in payload.get("tags").and_then(|v| v.as_array()).into_iter().flatten() {
        if let Some(s) = tag.as_str() {
            haystack.push('\n');
            haystack.push_str(s);
        }
    }
    for d in payload.get("decisions").and_then(|v| v.as_array()).into_iter().flatten() {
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
    for p in payload.get("participants").and_then(|v| v.as_array()).into_iter().flatten() {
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
    haystack.to_lowercase().contains(q)
}

fn note_list_item(payload: &Value) -> Value {
    let segments = payload.get("segments").and_then(|v| v.as_array());
    json!({
        "id": str_field(payload, "id"),
        "title": str_field(payload, "title"),
        "created_at": str_field(payload, "created_at"),
        "folder_id": str_field(payload, "folder_id"),
        "participants": payload.get("participants").cloned().unwrap_or(json!([])),
        "tags": payload.get("tags").cloned().unwrap_or(json!([])),
        "has_summary": !str_field(payload, "summary").is_empty(),
        "segment_count": segments.map(|s| s.len()).unwrap_or(0),
    })
}

fn collect_folders(store: &ServerStore) -> Vec<Value> {
    let mut seen = std::collections::BTreeMap::<String, String>::new();
    for n in store.notes.values().filter(|n| !n.deleted) {
        let folder_id = str_field(&n.payload, "folder_id");
        if folder_id.is_empty() {
            continue;
        }
        let name = str_field(&n.payload, "folder_name");
        let display = if name.is_empty() { folder_id.clone() } else { name };
        seen.entry(folder_id).or_insert(display);
    }
    seen
        .into_iter()
        .map(|(id, name)| json!({ "id": id, "name": name }))
        .collect()
}

fn strip_html_to_plain_text(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    if !raw.contains('<') {
        return raw.to_string();
    }
    let mut out = raw.to_string();
    for (from, to) in [
        ("<br>", "\n"),
        ("<br/>", "\n"),
        ("<br />", "\n"),
        ("&nbsp;", " "),
        ("&amp;", "&"),
        ("&lt;", "<"),
        ("&gt;", ">"),
        ("&quot;", "\""),
        ("&#39;", "'"),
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
    while plain.contains("\n\n\n") {
        plain = plain.replace("\n\n\n", "\n\n");
    }
    plain.trim().to_string()
}

fn format_note_full(note: &Value) -> String {
    let title = str_field(note, "title");
    let title_line = if title.is_empty() {
        "無題のノート".to_string()
    } else {
        title
    };
    let mut parts = vec![
        format!("# {title_line}"),
        format!("- ID: {}", str_field(note, "id")),
        format!("- 作成日時: {}", str_field(note, "created_at")),
        format!(
            "- 参加者: {}",
            join_str_array(note.get("participants"), "なし")
        ),
        format!("- タグ: {}", join_str_array(note.get("tags"), "なし")),
    ];
    let summary = str_field(note, "summary");
    if !summary.is_empty() {
        parts.push(String::new());
        parts.push("## 要約".to_string());
        parts.push(summary);
    }
    if let Some(decisions) = note.get("decisions").and_then(|v| v.as_array()) {
        if !decisions.is_empty() {
            parts.push(String::new());
            parts.push("## 決定事項".to_string());
            for d in decisions {
                if let Some(s) = d.as_str() {
                    parts.push(format!("- {s}"));
                }
            }
        }
    }
    if let Some(items) = note.get("action_items").and_then(|v| v.as_array()) {
        if !items.is_empty() {
            parts.push(String::new());
            parts.push("## アクション項目".to_string());
            for item in items {
                let done = item.get("done").and_then(|v| v.as_bool()).unwrap_or(false);
                let mark = if done { 'x' } else { ' ' };
                let text = item.get("text").and_then(|v| v.as_str()).unwrap_or("");
                let assignee = item
                    .get("assignee")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(|s| format!(" (@{s})"))
                    .unwrap_or_default();
                parts.push(format!("- [{mark}] {text}{assignee}"));
            }
        }
    }
    let manual = strip_html_to_plain_text(&str_field(note, "manual_notes"));
    if !manual.is_empty() {
        parts.push(String::new());
        parts.push("## 手入力メモ".to_string());
        parts.push(manual);
    }
    if let Some(segs) = note.get("segments").and_then(|v| v.as_array()) {
        if !segs.is_empty() {
            parts.push(String::new());
            parts.push("## 文字起こし".to_string());
            for seg in segs {
                let speaker = seg
                    .get("speaker")
                    .and_then(|v| v.as_str())
                    .unwrap_or("話者");
                let text = seg.get("text").and_then(|v| v.as_str()).unwrap_or("");
                parts.push(format!("[{speaker}] {text}"));
            }
        }
    }
    parts.join("\n")
}

fn join_str_array(value: Option<&Value>, empty_label: &str) -> String {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return empty_label.to_string();
    };
    let items: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
    if items.is_empty() {
        empty_label.to_string()
    } else {
        items.join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{build_test_router, test_store_with_notes};
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use serde_json::json;
    use tower::ServiceExt;

    async fn mcp_post(
        app: &axum::Router,
        body: Value,
        token: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header("content-type", "application/json");
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        let req = req.body(Body::from(body.to_string())).unwrap();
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
    async fn mcp_auth_required_when_token_set() {
        let app = build_test_router(Some("secret"), test_store_with_notes());
        let (status, _) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"ping"}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"ping"}),
            Some("secret"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"], json!({}));
    }

    #[tokio::test]
    async fn mcp_no_auth_when_token_unset() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"ping"}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"], json!({}));
    }

    #[tokio::test]
    async fn mcp_notification_returns_202() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body, Value::Null);
    }

    #[tokio::test]
    async fn mcp_initialize() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(body["result"]["serverInfo"]["name"], "notelet-server-mcp");
    }

    #[tokio::test]
    async fn mcp_tools_list() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let tools = body["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 8);
        let names: Vec<_> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert!(names.contains(&"list_recent_notes"));
        assert!(names.contains(&"search_notes"));
        assert!(names.contains(&"get_note"));
        assert!(names.contains(&"list_folders"));
    }

    #[tokio::test]
    async fn mcp_tools_call_list_recent_excludes_deleted() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"tools/call",
                "params":{"name":"list_recent_notes","arguments":{"limit":10}}
            }),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let text = body["result"]["content"][0]["text"].as_str().unwrap();
        let items: Vec<Value> = serde_json::from_str(text).unwrap();
        let ids: Vec<_> = items.iter().map(|v| v["id"].as_str().unwrap()).collect();
        assert!(ids.contains(&"note-a"));
        assert!(!ids.contains(&"note-deleted"));
    }

    #[tokio::test]
    async fn mcp_tools_call_search() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"tools/call",
                "params":{"name":"search_notes","arguments":{"query":"キーワード"}}
            }),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let text = body["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("note-a"));
    }

    #[tokio::test]
    async fn mcp_tools_call_get_note() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"tools/call",
                "params":{"name":"get_note","arguments":{"id":"note-a"}}
            }),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let text = body["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("# ミーティング"));
    }

    #[tokio::test]
    async fn mcp_tools_call_list_folders() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"tools/call",
                "params":{"name":"list_folders","arguments":{}}
            }),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let text = body["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("work"));
    }

    #[tokio::test]
    async fn mcp_resources_list_and_read() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"resources/list"}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let resources = body["result"]["resources"].as_array().unwrap();
        assert!(resources.iter().any(|r| r["uri"] == "notelet://note/note-a"));

        let (status, body) = mcp_post(
            &app,
            json!({
                "jsonrpc":"2.0",
                "id":2,
                "method":"resources/read",
                "params":{"uri":"notelet://note/note-a"}
            }),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["result"]["contents"][0]["mimeType"],
            "text/markdown"
        );
    }

    #[tokio::test]
    async fn mcp_write_tools_and_chat_tools_work() {
        let mut store = test_store_with_notes();
        store.chats.insert(
            "chat-1".to_string(),
            RemoteChatRecord {
                id: "chat-1".to_string(),
                kind: "main".to_string(),
                updated_at: "2025-01-03T00:00:00Z".to_string(),
                deleted: false,
                payload: json!({ "messages": [{ "role": "user", "text": "会議の要点" }] }),
            },
        );
        let app = build_test_router(None, store);

        let (st, res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": { "name": "search_chats", "arguments": { "query": "要点" } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let txt = res["result"]["content"][0]["text"].as_str().unwrap();
        assert!(txt.contains("chat-1"));

        let (st, _) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": { "name": "append_note_memo", "arguments": { "note_id": "note-a", "memo": "追記テスト" } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, _) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "note_id": "note-a", "tags": ["a", "b"] } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, note_res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": { "name": "get_note", "arguments": { "note_id": "note-a" } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let note_txt = note_res["result"]["content"][0]["text"].as_str().unwrap();
        assert!(note_txt.contains("追記テスト"));
        assert!(note_txt.contains("a, b"));
    }

    #[tokio::test]
    async fn mcp_mutations_bump_sync_seq_record_revisions_and_emit_utc_millis() {
        let state = AppState::new_for_test(None, test_store_with_notes());
        let initial_seq = state.db.load_snapshot().unwrap().notes["note-a"].sync_seq;
        let app = crate::build_test_router_with_state(state.clone());

        let (st, _) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "append_note_memo", "arguments": { "note_id": "note-a", "memo": "メモ1" } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let after_memo = state.db.load_snapshot().unwrap().notes["note-a"].clone();
        assert_eq!(after_memo.sync_seq, initial_seq + 1);
        assert!(after_memo.updated_at.ends_with('Z'));
        assert_eq!(after_memo.updated_at.len(), 24); // YYYY-MM-DDTHH:MM:SS.mmmZ

        let (st, _) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "note_id": "note-a", "tags": ["t1"] } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let after_tags = state.db.load_snapshot().unwrap().notes["note-a"].clone();
        assert_eq!(after_tags.sync_seq, initial_seq + 2);
        assert!(after_tags.updated_at.ends_with('Z'));
        assert_eq!(after_tags.updated_at.len(), 24);

        let revs = state.db.list_revisions("note-a").unwrap();
        assert_eq!(revs.len(), 2);
        assert_eq!(revs[0].reason, "before_update");
        assert_eq!(revs[1].reason, "before_update");
    }
}
