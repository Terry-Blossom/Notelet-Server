# Notelet-Server

Tailscale 経由で Notelet（Windows / Android クライアント）とノート・チャット・録音中ステータスを同期し、必要に応じて重い処理を Windows 本体サーバー側へオフロードするためのコンパニオンサーバーです。

## 特徴
- **外部データベース不要**: クラウド DB（D1 等）を使わず、Windows PC 内のローカル JSON ストア（`%LOCALAPPDATA%\Notelet-Server\notelet-server-store.json`）に保存します。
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

## Notelet アプリ側の設定
1. Notelet の **設定 ＞ 同期** を開く
2. **Notelet-Server (Tailscale)** を選択
3. サーバー URL に `http://<TailscaleのIPまたはMagicDNS>:8765` を入力して接続テスト・保存
