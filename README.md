# Notelet-Server

Tailscale 経由で Notelet（Windows / Android クライアント）とノート・チャット・録音中ステータスを同期し、必要に応じて重い処理を Windows 本体サーバー側へオフロードするためのコンパニオンサーバーです。

## 特徴
- **外部データベース不要**: クラウド DB（D1 等）を使わず、Windows PC 内の SQLite（`%LOCALAPPDATA%\Notelet-Server\notelet-server.db`）に保存します（旧 JSON ストアからの自動移行対応）。
- **Tailscale 完結**: Tailscale のプライベート IP（例: `http://100.x.y.z:8765`）または MagicDNS 名（例: `http://my-pc.tailnet.ts.net:8765`）で安全に接続できます。
- **双方向同期**: ノート、削除情報、メインチャット履歴、ポップアップチャット、録音中プレゼンスに対応。

## 起動方法（Windows）
```powershell
# 任意: 認証トークンを設定する場合
$env:NOTELET_SERVER_TOKEN = "your-secret-token"

# 起動（既定ポート: 8765）
.\Notelet-Server_windows_x64.exe
```

### 環境変数
- `NOTELET_SERVER_PORT`: 待ち受けポート（既定: `8765`）
- `NOTELET_SERVER_BIND`: バインドアドレス（既定: `0.0.0.0`）
- `NOTELET_SERVER_TOKEN`: Bearer 認証トークン（未設定時はトークンなしでアクセス可能）
- `NOTELET_SERVER_DATA_DIR`: データ保存先ディレクトリ
- `NOTELET_SERVER_WHISPER_URL`: ローカル Whisper サーバー URL（既定: `http://127.0.0.1:8178/inference`）
- `NOTELET_SERVER_PROXY_ALLOW_HOSTS`: `/api/process/proxy` の許可ホスト（カンマ区切り、SSRF 対策）

## Notelet アプリ側の設定
1. Notelet の **設定 ＞ 同期** を開く
2. **Notelet-Server (Tailscale)** を選択
3. サーバー URL に `http://<TailscaleのIPまたはMagicDNS>:8765` を入力して接続テスト・保存

## MCP（HTTP JSON-RPC）

Tailscale 上で同期済みノートを、MCP 対応クライアント（Cursor など）から参照・検索できます。

- **エンドポイント**: `POST /mcp`（MCP Streamable HTTP / JSON-RPC 2.0）
- **認証**: `NOTELET_SERVER_TOKEN` を設定している場合は `Authorization: Bearer <token>` が必要
- **Notification**（`id` なし）: `202 Accepted`（空ボディ）
- **Request**（`id` あり）: `jsonrpc: "2.0"` 形式のレスポンス

対応メソッドは Notelet 本体の `mcp-server/index.mjs` と同様です（`initialize`, `ping`, `tools/list`, `tools/call`, `resources/list`, `resources/read`）。削除済みノート（`deleted: true`）はツール・リソースの結果から除外されます。

### Cursor への接続例（`mcp.json`）

リモートの Streamable HTTP として URL を指定します（Tailscale のホスト名を使用）。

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

`NOTELET_SERVER_TOKEN` を未設定にしている場合は `headers` を省略できます。

## アップデート（Windows）

### API で更新可否を確認

`GET /api/update/check`（Bearer 認証は他 API と同様）で、稼働中バージョンと GitHub の最新リリースを比較できます。

```json
{
  "current_version": "0.1.0",
  "latest_version": "0.2.0",
  "update_available": true,
  "release_url": "https://github.com/Terry-Blossom/Notelet-Server/releases/tag/v0.2.0",
  "download_url": "https://github.com/.../Notelet-Server_windows_x64.exe",
  "checked_at": "2025-01-01T00:00:00Z"
}
```

環境変数:

- `NOTELET_SERVER_UPDATE_CHECK`: `0` / `false` で GitHub 照会を無効化（既定: 有効）
- `NOTELET_SERVER_UPDATE_REPO`: 照会先リポジトリ（既定: `Terry-Blossom/Notelet-Server`）
- `NOTELET_SERVER_GITHUB_TOKEN`: レート制限緩和用の任意トークン

### 手動・定期更新スクリプト

`scripts/` に PowerShell を同梱しています。

```powershell
# 最新リリースへ更新（稼働中サーバーがあれば /health で現行バージョンを参照）
.\scripts\Update-NoteletServer.ps1 -ServerUrl "http://127.0.0.1:8765" -Restart

# 毎週日曜 3:00 に更新チェック（タスク スケジューラ登録）
.\scripts\Register-NoteletServerUpdateTask.ps1 -ServerUrl "http://127.0.0.1:8765"
```

### リリースの切り方

1. `Cargo.toml` の `version` を更新して `main` にマージ
2. タグ `vX.Y.Z` を push → GitHub Actions が Windows ビルドを Release に添付

```bash
git tag v0.2.0
git push origin v0.2.0
```
