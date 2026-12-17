use crate::{
    compare_timestamps,
    store::{NoteMutateError, NoteMutationOutcome},
    AppState, RemoteChatRecord, RemoteNote, ServerStore,
};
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

    let Some(id) = body.get("id").cloned() else {
        return Ok(StatusCode::ACCEPTED.into_response());
    };

    let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let params = body.get("params").cloned().unwrap_or(Value::Null);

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
            list_resources(params, &guard)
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
                    "id": { "type": "string", "description": "ノート ID（note_id の別名）" },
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
                    "id": { "type": "string", "description": "ノート ID（note_id の別名）" },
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
            Ok(tool_text_result(
                &serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into()),
            ))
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
            Ok(tool_text_result(
                &serde_json::to_string_pretty(&matches).unwrap_or_else(|_| "[]".into()),
            ))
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
            Ok(tool_text_result(
                &serde_json::to_string_pretty(&folders).unwrap_or_else(|_| "[]".into()),
            ))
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
            Ok(tool_text_result(
                &serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into()),
            ))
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
            Ok(tool_text_result(
                &serde_json::to_string_pretty(&matches).unwrap_or_else(|_| "[]".into()),
            ))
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
            let outcome =
                state.mutate_active_note(&note_id, "before_update", false, |existing, next_ts| {
                    let mut updated = existing.clone();
                    let Some(obj) = updated.payload.as_object_mut() else {
                        return Err(NoteMutateError::InvalidPayload(format!(
                            "ノート {} の payload が JSON オブジェクトではないため更新できません。",
                            existing.id
                        )));
                    };
                    let prev = obj
                        .get("manual_notes")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .trim_end();
                    let next_memo = append_memo_safely(prev, &memo);
                    obj.insert("manual_notes".to_string(), Value::String(next_memo));
                    updated.updated_at = next_ts;
                    Ok(updated)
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
                Err(NoteMutateError::InvalidPayload(msg)) => Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": msg }],
                })),
                Err(NoteMutateError::Internal(e)) => Err(json!({ "code": -32603, "message": e })),
            }
        }
        "update_note_tags" => {
            let note_id = arg_note_id(&args).unwrap_or_default();
            let Some(arr) = args.get("tags").and_then(|v| v.as_array()) else {
                return Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": "tags は文字列配列で指定してください。" }],
                }));
            };
            let mut tags: Vec<String> = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(s) = item.as_str() else {
                    return Ok(json!({
                        "isError": true,
                        "content": [{ "type": "text", "text": "tags の各要素は文字列である必要があります。" }],
                    }));
                };
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    tags.push(trimmed.to_string());
                }
            }
            let outcome =
                state.mutate_active_note(&note_id, "before_update", false, |existing, next_ts| {
                    let mut updated = existing.clone();
                    let Some(obj) = updated.payload.as_object_mut() else {
                        return Err(NoteMutateError::InvalidPayload(format!(
                            "ノート {} の payload が JSON オブジェクトではないため更新できません。",
                            existing.id
                        )));
                    };
                    obj.insert(
                        "tags".to_string(),
                        Value::Array(tags.iter().cloned().map(Value::String).collect()),
                    );
                    updated.updated_at = next_ts;
                    Ok(updated)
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
                Err(NoteMutateError::InvalidPayload(msg)) => Ok(json!({
                    "isError": true,
                    "content": [{ "type": "text", "text": msg }],
                })),
                Err(NoteMutateError::Internal(e)) => Err(json!({ "code": -32603, "message": e })),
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

const RESOURCES_PAGE_SIZE: usize = 50;

fn list_resources(params: &Value, store: &ServerStore) -> Result<Value, Value> {
    let offset = match params.get("cursor").and_then(|v| v.as_str()).map(str::trim) {
        Some(raw) if !raw.is_empty() => {
            let num_str = raw.strip_prefix("offset:").unwrap_or(raw);
            num_str.parse::<usize>().map_err(|_| {
                json!({
                    "code": -32602,
                    "message": format!("Invalid cursor: {raw}"),
                })
            })?
        }
        _ => 0,
    };
    let all = active_notes_sorted(store);
    let total = all.len();
    let resources: Vec<Value> = all
        .into_iter()
        .skip(offset)
        .take(RESOURCES_PAGE_SIZE)
        .map(|(_, p)| {
            let id = str_field(&p, "id");
            let title = str_field(&p, "title");
            json!({
                "uri": format!("notelet://note/{id}"),
                "name": if title.is_empty() { "無題のノート" } else { title.as_str() },
                "mimeType": "text/markdown",
            })
        })
        .collect();
    let mut result = json!({ "resources": resources });
    if offset.saturating_add(RESOURCES_PAGE_SIZE) < total {
        result["nextCursor"] =
            Value::String(offset.saturating_add(RESOURCES_PAGE_SIZE).to_string());
    }
    Ok(result)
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
    items.sort_by(|a, b| {
        compare_timestamps(&b.updated_at, &a.updated_at).then_with(|| a.id.cmp(&b.id))
    });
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
        compare_timestamps(&kb, &ka).then_with(|| a.0.id.cmp(&b.0.id))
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
    store
        .notes
        .get(note_id)
        .filter(|n| !n.deleted)
        .map(|n| n.payload.clone())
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
        let display = if name.is_empty() {
            folder_id.clone()
        } else {
            name
        };
        seen.entry(folder_id).or_insert(display);
    }
    seen.into_iter()
        .map(|(id, name)| json!({ "id": id, "name": name }))
        .collect()
}

fn looks_like_html(raw: &str) -> bool {
    const HTML_TAGS: &[&str] = &[
        "p",
        "div",
        "br",
        "ul",
        "ol",
        "li",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "strong",
        "em",
        "b",
        "i",
        "u",
        "s",
        "span",
        "blockquote",
        "pre",
        "code",
        "a",
    ];
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'<' {
            let mut j = i + 1;
            if j < bytes.len() && bytes[j] == b'/' {
                j += 1;
            }
            let start = j;
            while j < bytes.len() && bytes[j].is_ascii_alphanumeric() {
                j += 1;
            }
            if j > start && j < bytes.len() {
                let next = bytes[j];
                if next == b'>' || next == b'/' || next.is_ascii_whitespace() {
                    let tag = raw[start..j].to_ascii_lowercase();
                    if HTML_TAGS.contains(&tag.as_str()) {
                        return true;
                    }
                }
            }
        }
        i += 1;
    }
    false
}

fn escape_html(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn append_memo_safely(prev: &str, memo: &str) -> String {
    if prev.is_empty() {
        return memo.to_string();
    }
    if looks_like_html(prev) {
        let normalized = memo.replace("\r\n", "\n");
        let escaped = escape_html(&normalized).replace('\n', "<br />");
        format!("{prev}<p>{escaped}</p>")
    } else {
        format!("{prev}\n{memo}")
    }
}

fn strip_html_to_plain_text(raw: &str) -> String {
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

    async fn mcp_post(app: &axum::Router, body: Value, token: Option<&str>) -> (StatusCode, Value) {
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
        let (status, _) =
            mcp_post(&app, json!({"jsonrpc":"2.0","id":1,"method":"ping"}), None).await;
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
        let (status, body) =
            mcp_post(&app, json!({"jsonrpc":"2.0","id":1,"method":"ping"}), None).await;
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
        assert!(resources
            .iter()
            .any(|r| r["uri"] == "notelet://note/note-a"));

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
        assert_eq!(body["result"]["contents"][0]["mimeType"], "text/markdown");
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

    #[tokio::test]
    async fn mcp_id_null_is_request_not_notification() {
        let app = build_test_router(None, test_store_with_notes());
        let (status, body) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":null,"method":"ping"}),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["jsonrpc"], "2.0");
        assert_eq!(body["id"], Value::Null);
        assert_eq!(body["result"], json!({}));
    }

    #[tokio::test]
    async fn mcp_append_memo_handles_html_and_plain_text_safely() {
        let mut store = test_store_with_notes();
        store.notes.insert(
            "html-note".to_string(),
            RemoteNote {
                id: "html-note".to_string(),
                updated_at: "2025-01-03T00:00:00Z".to_string(),
                deleted: false,
                device_id: "pc".to_string(),
                payload: json!({
                    "id": "html-note",
                    "title": "HTMLメモ",
                    "manual_notes": "<p>既存メモ</p>"
                }),
                sync_seq: 0,
            },
        );
        let state = AppState::new_for_test(None, store);
        let app = crate::build_router(state.clone());

        let (st, res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "append_note_memo",
                    "arguments": { "id": "html-note", "memo": "<b>追記</b> & 次行\n2行目" }
                }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(res["result"]["isError"].is_null());
        let saved = state.db.load_snapshot().unwrap().notes["html-note"].payload["manual_notes"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            saved,
            "<p>既存メモ</p><p>&lt;b&gt;追記&lt;/b&gt; &amp; 次行<br />2行目</p>"
        );

        let (st, get_res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "get_note", "arguments": { "note_id": "html-note" } }
            }),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let text = get_res["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("既存メモ\n<b>追記</b> & 次行\n2行目"));
    }

    #[tokio::test]
    async fn mcp_update_tags_validates_array_and_schemas_include_id_alias() {
        let state = AppState::new_for_test(None, test_store_with_notes());
        let app = crate::build_router(state.clone());

        // tools/list schemas expose `id` alias on both write tools
        let (_, list_res) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
            None,
        )
        .await;
        let tools = list_res["result"]["tools"].as_array().unwrap();
        for name in ["append_note_memo", "update_note_tags"] {
            let tool = tools.iter().find(|t| t["name"] == name).unwrap();
            assert!(tool["inputSchema"]["properties"].get("id").is_some());
        }

        // missing tags -> isError: true, existing tags preserved
        let (_, res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "note_id": "note-a" } }
            }),
            None,
        )
        .await;
        assert_eq!(res["result"]["isError"], true);
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["note-a"].payload["tags"],
            json!(["sync"])
        );

        // non-array tags -> isError: true
        let (_, res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "note_id": "note-a", "tags": "oops" } }
            }),
            None,
        )
        .await;
        assert_eq!(res["result"]["isError"], true);

        // non-string element -> isError: true
        let (_, res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "note_id": "note-a", "tags": ["ok", 123] } }
            }),
            None,
        )
        .await;
        assert_eq!(res["result"]["isError"], true);
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["note-a"].payload["tags"],
            json!(["sync"])
        );

        // explicit empty array clears tags
        let (_, res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "id": "note-a", "tags": [] } }
            }),
            None,
        )
        .await;
        assert!(res["result"]["isError"].is_null());
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["note-a"].payload["tags"],
            json!([])
        );
    }

    #[tokio::test]
    async fn mcp_write_tools_reject_non_object_payload() {
        let mut store = ServerStore::default();
        store.notes.insert(
            "bad-obj".to_string(),
            RemoteNote {
                id: "bad-obj".to_string(),
                updated_at: "2025-01-01T00:00:00Z".to_string(),
                deleted: false,
                device_id: "pc".to_string(),
                payload: Value::Null,
                sync_seq: 0,
            },
        );
        let state = AppState::new_for_test(None, store);
        let initial_seq = state.db.load_snapshot().unwrap().notes["bad-obj"].sync_seq;
        let app = crate::build_router(state.clone());

        let (_, memo_res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "append_note_memo", "arguments": { "note_id": "bad-obj", "memo": "hi" } }
            }),
            None,
        )
        .await;
        assert_eq!(memo_res["result"]["isError"], true);

        let (_, tag_res) = mcp_post(
            &app,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "update_note_tags", "arguments": { "note_id": "bad-obj", "tags": ["t"] } }
            }),
            None,
        )
        .await;
        assert_eq!(tag_res["result"]["isError"], true);
        assert_eq!(
            state.db.load_snapshot().unwrap().notes["bad-obj"].sync_seq,
            initial_seq
        );
    }

    #[tokio::test]
    async fn mcp_resources_list_paginates_with_cursor() {
        let mut store = ServerStore::default();
        for i in 0..55 {
            let id = format!("n-{i:03}");
            store.notes.insert(
                id.clone(),
                RemoteNote {
                    id: id.clone(),
                    updated_at: format!("2026-01-01T00:{:02}:00Z", i),
                    deleted: false,
                    device_id: "pc".to_string(),
                    payload: json!({ "id": id, "title": format!("Note {i}") }),
                    sync_seq: 0,
                },
            );
        }
        let app = build_test_router(None, store);

        let (st, p1) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":1,"method":"resources/list","params":{}}),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(p1["result"]["resources"].as_array().unwrap().len(), 50);
        let next_cursor = p1["result"]["nextCursor"].as_str().unwrap().to_string();
        assert_eq!(next_cursor, "50");

        let (st, p2) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":2,"method":"resources/list","params":{"cursor": next_cursor}}),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(p2["result"]["resources"].as_array().unwrap().len(), 5);
        assert!(p2["result"].get("nextCursor").is_none());

        let (st, bad) = mcp_post(
            &app,
            json!({"jsonrpc":"2.0","id":3,"method":"resources/list","params":{"cursor": "bad"}}),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(bad["error"]["code"], -32602);
    }
}
