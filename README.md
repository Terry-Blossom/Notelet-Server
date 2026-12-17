# Notelet-Server v0.4.0

Windows / LAN / Tailscale / リバースプロキシ上で動作する Notelet コンパニオンサーバーです。SQLite 単一情報源（WAL + FTS5）、Sync v2 統一エンティティ同期、SSE リアルタイム通知、楽観ロック、冪等キー、プレゼンス競合検知、MCP 8 ツール、ローカル Whisper オフロード、観測性・レート制限を備えます。

## 特徴
- **外部データベース不要**: SQLite（既定 `%LOCALAPPDATA%\Notelet-Server\notelet-server.db`）を単一情報源として直接読み書きします（全件メモリ常駐なし、起動時 `quick_check`、12 時間ごとの自動 `VACUUM INTO` バックアップ 5 世代保持、終了時 `wal_checkpoint(TRUNCATE)`）。
- **Sync v2 & SSE**: `note` / `chat` / `folder` / `recipe` / `dictionary` を共通 `server_seq`・`version`・`change_log` で統合同期し、`GET /api/v2/events` で変更・プレゼンスをリアルタイム配信します。
- **後方互換**: 既存 `v1` エンドポイントと既存 SQLite DB（`notes`, `chats`, `presences`, `sync_meta`, `note_revisions`）を非破壊で維持し、`v1` / `v2` / `mcp` の全更新が同じ `server_seq`・`version`・`change_log`・`notes_fts`・SSE broadcast を通ります。
- **全文検索（FTS5）**: `notes_fts`（`unicode61`）と日本語部分一致向け SQL `LIKE` フォールバックを併用します。
- **安全性と制御**: Bearer トークン認証（URL クエリ不可）、定数時間比較、IP 単位の認証失敗レート制限、SSRF 対策（DNS 解決後 IP 検証・リダイレクト禁止）、ASR/Proxy 同時実行セマフォ、構造化 `tracing` ログ（Authorization ヘッダ・トークンは絶対に出力しない）。

## 起動方法（Windows）
```powershell
# 推奨: 認証トークンを設定して起動
$env:NOTELET_SERVER_TOKEN = "your-secret-token"
.\Notelet-Server_windows_x64.exe
```

## 設定（環境変数 & `config.toml`）

`<data_dir>/config.toml` を配置すると起動時に読み込みます（テンプレート: [`config.example.toml`](config.example.toml)）。**環境変数が設定されている場合は、環境変数が `config.toml` より優先されます。**

| 環境変数 | `config.toml` キー | 既定値 | 説明 |
| --- | --- | --- | --- |
| `NOTELET_SERVER_PORT` | `port` | `8765` | 待ち受けポート |
| `NOTELET_SERVER_BIND` | `bind` | `0.0.0.0` | バインドアドレス（ローカル完結時は `127.0.0.1` 推奨） |
| `NOTELET_SERVER_TOKEN` | `token` | 未設定 | Bearer 認証トークン（秘密情報は環境変数推奨） |
| `NOTELET_SERVER_DATA_DIR` | — | `%LOCALAPPDATA%\Notelet-Server` | DB・バックアップ・`config.toml` の配置ディレクトリ |
| `NOTELET_SERVER_LOG_DIR` | `log_dir` | 未設定 | 日次ログ出力先（`notelet-server-YYYY-MM-DD.log`、7 ファイル保持） |
| `RUST_LOG` | `log_level` | `info` | ログレベル（`tracing-subscriber` EnvFilter 形式） |
| `NOTELET_SERVER_CORS_ORIGINS` | `cors_origins` | 未設定（permissive） | 許可オリジン（カンマ区切りまたは TOML 配列） |
| `NOTELET_SERVER_PRESENCE_TTL_SECS` | `presence_ttl_secs` | `120` | 録音中プレゼンスの TTL（秒、最大 30 日） |
| `NOTELET_SERVER_ASR_MAX_CONCURRENCY` | `asr_max_concurrency` | `2` | `/api/asr/transcribe` 最大同時実行数（超過時 `429`） |
| `NOTELET_SERVER_PROXY_MAX_CONCURRENCY` | `proxy_max_concurrency` | `8` | `/api/process/proxy` 最大同時実行数（超過時 `429`） |
| `NOTELET_SERVER_AUTH_MAX_FAILURES_PER_MIN` | `auth_max_failures_per_min` | `10` | 同一 IP の 60 秒間認証失敗上限（超過時 `429` + `Retry-After: 60`） |
| `NOTELET_SERVER_WHISPER_URL` | `whisper_url` | `http://127.0.0.1:8178/inference` | ローカル Whisper サーバー URL |
| `NOTELET_SERVER_PROXY_ALLOW_HOSTS` | `proxy_allow_hosts` | 主要 AI API + loopback | `/api/process/proxy` 許可ホスト（カンマ区切りまたは配列） |
| `NOTELET_SERVER_UPDATE_CHECK` | `update_check_enabled` | `true` | `0` / `false` で GitHub 更新照会を無効化 |
| `NOTELET_SERVER_UPDATE_REPO` | `update_repo` | `Terry-Blossom/Notelet-Server` | 更新照会リポジトリ |
| `NOTELET_SERVER_GITHUB_TOKEN` | `github_token` | 未設定 | GitHub API レート制限緩和用トークン |

## API 一覧

認証有効時、`GET /health` 以外の全エンドポイントに `Authorization: Bearer <token>` ヘッダが必要です（URL クエリによるトークン指定は拒否します）。

### ヘルス・診断
- `GET /health`: `{ "ok": true, "service": "notelet-server", "version": "0.4.0" }`（SQLite `SELECT 1` 失敗時 `503`）
- `GET /health?detail=1`: 上記に `db_ok`, `latest_seq`, `uptime_secs`, `entity_counts`, `active_presences`, `sse_subscribers` を追加
- `GET /api/status`（要認証）: `GET /health?detail=1` と同一の詳細診断 JSON

### Sync v2 & リアルタイム（SSE）
- `GET /api/v2/handshake`（要認証）:
  ```json
  {
    "protocol_version": 2,
    "server_version": "0.4.0",
    "server_time": "2026-12-17T01:30:00.000Z",
    "latest_seq": 225,
    "auth_required": true,
    "features": ["sync_v2", "sse", "optimistic_lock", "idempotency", "fts5", "unified_entities", "revisions", "manifest", "presence_conflict"],
    "entity_counts": { "note": 65, "chat": 41, "folder": 0, "recipe": 0, "dictionary": 0 }
  }
  ```
- `POST /api/v2/sync`（要認証）:
  - `entity_type`: `"note" | "chat" | "folder" | "recipe" | "dictionary"`
  - `limit`: 既定 `200`（`1..=500`）
  - `base_version`: 楽観ロック（`version_mismatch` 競合検出。`null` の場合は新規作成または LWW フォールバック）
  - `idempotency_key`: 任意（1〜128 文字、24 時間保持）。再送時は前回結果を返却
  - 同一内容（`deleted` と `payload` が同一）は `version_mismatch` にせず冪等 `accepted`
  - 非空 `segments` の空配列上書きは `allow_clear_segments: true` がない限り `empty_segments_overwrite` 競合で拒否
  - `changes` はクライアント時計のズレに影響されない `change_log.server_seq > since_seq` 順でページング返却
- `GET /api/v2/events`（要認証・SSE、`Content-Type: text/event-stream`）:
  - 25 秒間隔 keep-alive コメント
  - `event: connected` / `data: {"latest_seq":226,"server_version":"0.4.0"}`
  - `event: change` / `data: {"latest_seq":227,"entity_type":"note","entity_id":"...","version":5,"deleted":false}`
  - `event: presence` / `data: {"action":"upsert"|"delete","note_id":"...","device_id":"...","device_name":"...","heartbeat_at":"..."}`
- `GET /api/v2/devices`（要認証）: 同期履歴のある端末一覧（`device_id`, `device_name`, `platform`, `app_version`, `last_seen_at`, `last_seq`）

### Sync v1（後方互換）
- `POST /api/sync/notes`（`seq:` カーソル・レガシー時刻カーソル両対応、`empty_segments_overwrite` ガード、リビジョン保存）
- `GET /api/sync/manifest`（ペイロード除外・SQLite `json_array_length` で `seg_cnt` を返却）
- `GET /api/notes/:id`
- `GET /api/notes/:id/revisions`
- `POST /api/notes/:id/revisions/:rev_id/restore`
- `POST /api/sync/chats`

### プレゼンス（競合検知対応）
- `GET /api/presence`（期限切れ自動削除後の一覧）
- `POST /api/presence`: 任意 `force?: bool`（既定 `false`）。有効 TTL 内の別 `device_id` が録音中かつ `!force` の場合は **HTTP `409 Conflict`**（`{ "error": "...", "active_presence": { ... } }`）。成功時は SSE `presence` (`upsert`) 送信。
- `DELETE /api/presence?note_id=...&device_id=...`: 所有 `device_id` 一致時のみ削除し、SSE `presence` (`delete`) 送信。

### オフロード・更新
- `POST /api/asr/transcribe`: ローカル Whisper 転送（最大 50MB、同時実行制限超過時 `429` + `Retry-After: 5`）。任意ヘッダ `Idempotency-Key`（1〜128 文字）で成功結果を 24 時間キャッシュし再実行を防止。
- `POST /api/process/proxy`: 許可ホスト限定プロキシ（同時実行制限超過時 `429` + `Retry-After: 5`、SSRF 検証・リダイレクト無効）。
- `GET /api/update/check`: GitHub Releases の最新バージョンと比較。

## MCP（HTTP JSON-RPC 2.0）
- **エンドポイント**: `POST /mcp`（要 Bearer 認証、Notification は `202 Accepted`）
- **対応メソッド**: `initialize`, `ping`, `tools/list`, `tools/call`, `resources/list`, `resources/read`
- **全 8 ツール**:
  1. `list_recent_notes`（`limit`, `folder_id` / `folder`）
  2. `search_notes`（`query`, `limit`, `folder_id` / `folder` — FTS5 + 日本語 `LIKE` フォールバック）
  3. `get_note`（`note_id` / `id`）
  4. `list_folders`
  5. `list_recent_chats`（`limit`, `kind`）
  6. `search_chats`（`query`, `limit`）
  7. `append_note_memo`（`note_id` / `id`, `memo` — HTML/プレーン自動判別、`version`/`sync_seq`/`change_log`/`notes_fts`/SSE 連動）
  8. `update_note_tags`（`note_id` / `id`, `tags` — 同上）

```json
{
  "mcpServers": {
    "notelet-server": {
      "url": "http://my-pc.tailnet.ts.net:8765/mcp",
      "headers": {
        "Authorization": "Bearer your-secret-token"
      }
    }
  }
}
```

## Windows 常駐・自動更新スクリプト
`scripts/` 配下に PowerShell スクリプトを同梱しています。

```powershell
# バックグラウンド起動・状態確認・通常停止
.\scripts\Start-NoteletServer.ps1
.\scripts\Start-NoteletServer.ps1 -Status
.\scripts\Start-NoteletServer.ps1 -Stop

# ログオン時自動起動タスクの登録（トークンはユーザー環境変数に保持）
.\scripts\Register-NoteletServerTask.ps1

# GitHub Releases から更新（SHA256SUMS.txt があれば検証）
.\scripts\Update-NoteletServer.ps1 -ServerUrl "http://127.0.0.1:8765" -Restart

# 毎週日曜 3:00 の更新タスク登録
.\scripts\Register-NoteletServerUpdateTask.ps1 -ServerUrl "http://127.0.0.1:8765"
```

## セキュリティ推奨設定
- 必ず十分な強度の `NOTELET_SERVER_TOKEN` を設定し、`config.toml` ではなく環境変数で管理してください。
- Tailscale や Caddy / Nginx / Cloudflare Tunnel の背後で動かす場合は `NOTELET_SERVER_BIND=127.0.0.1` に限定し、外部公開時は必ず HTTPS を使用してください。
- ブラウザクライアントを使う場合は `NOTELET_SERVER_CORS_ORIGINS` に必要なオリジンのみを列挙してください。
- リバースプロキシをローカルに置く場合、IP レート制限のピア IP はプロキシの接続元になるため、必要に応じてプロキシ側でもレート制限を設定してください。
- `NOTELET_SERVER_LOG_DIR` のログファイルには `Authorization` ヘッダやトークンは記録されませんが、エラーや監査イベント（`audit`）が含まれるためアクセス権を限定してください。

## 開発・検証
```powershell
$env:CARGO_TARGET_DIR = "$env:USERPROFILE\.cargo-target-notelet-server"
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

## モジュール構成
```text
src/
  main.rs          # 起動・設定・tracing・SQLite 初期化・graceful shutdown
  config.rs        # config.toml 読込（環境変数優先）・日次ログローテーション
  models.rs        # 共有データ型・SSE メッセージ・時刻/HTML ヘルパー
  state.rs         # AppState（メモリ常駐キャッシュなし）・認証・レート制限・ApiError
  store.rs         # SQLite 単一情報源・v0.4.0 スキーマ/バックフィル・FTS5・Sync v1/v2
  asr.rs           # ローカル Whisper 転送・セマフォ・Idempotency-Key
  mcp.rs           # MCP JSON-RPC 2.0（8 ツール + resources）
  security.rs      # 定数時間比較・SSRF / DNS リバインディング検証
  update.rs        # GitHub Releases 更新確認（SemVer 2.0.0）
  routes/
    mod.rs         # Router・TraceLayer・CORS・/health・/api/status
    sync.rs        # v1 sync / manifest / note / revisions / chats
    v2.rs          # v2 handshake / sync / events (SSE) / devices
    presence.rs    # presence CRUD + 409 Conflict + force + SSE
    proxy.rs       # /api/process/proxy + セマフォ
```
