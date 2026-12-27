# API キーと環境設定

[目次](README.md)

## 取引所の API キー

キーが必要なのは、口座情報の取得と実注文だけ。データの取得、バックテスト、`dry_run`、`dry_run_multi` には不要。

### 設定ファイル

ホームディレクトリの `.rusty-bot/.env` に、全取引所のキーをまとめて書く。

```sh
BITBANK_API_KEY=取引所から提供されるAPIキー
BITBANK_API_SECRET=取引所から提供されるAPIシークレット
BINANCE_API_KEY=...
BINANCE_API_SECRET=...
# テストネット（production=False）は末尾に _TEST を付ける
BINANCE_API_KEY_TEST=...
BINANCE_API_SECRET_TEST=...
```

名前は `{取引所名}_API_KEY` と `{取引所名}_API_SECRET`。取引所名は大文字にする。ファイルは自分だけが読めるようにし（`chmod 600 ~/.rusty-bot/.env`）、リポジトリに入れない。

ファイルがなければ、同じ名前の環境変数を読む。環境変数では `_TEST` を付けず、本番とテストネットの両方で同じ名前を使う。

環境変数 `RBOT_PUBLIC_ONLY=1` を設定すると、キーを一切読まない。公開データだけを使うときに指定する。

### 安全に使うために

- 権限は注文と参照だけにする。出金の権限は付けない。取引所が対応していれば、使える IP アドレスも制限する。
- キーをソースコード、ノートブック、チャット、`note` などの記録に書かない。
- 漏れたと思ったら、取引所の画面ですぐに無効にする。

Hyperliquid では、`HYPERLIQUID_API_KEY` に本体口座のアドレス、`HYPERLIQUID_API_SECRET` に API ウォレットの秘密鍵を使う。今は市場データだけに対応しているので、どちらも不要。本体口座の秘密鍵は使わない。

## 環境変数

| 名前 | 既定値 | 意味 |
|---|---|---|
| `RBOT_DB_ROOT` | OS ごとのアプリのデータ用フォルダー | 約定データと実行記録の保存先。[データの取得と保存](data.md#保存場所と容量) |
| `RBOT_PUBLIC_ONLY` | なし | 設定すると API キーを読まない |
| `RBOT_ORDER_ACCOUNT` | `default` | 実注文の記録を分ける、口座の別名。[実注文の管理と復旧](real-orders.md#再起動と保存先) |
| `RBOT_ORDER_DIR` | OS ごとのアプリのデータ用フォルダー | 実注文の記録の保存先（絶対パス） |
| `RBOT_AI_EVALUATE` | なし | `1` で、AI から組み込み戦略の検証を実行できる。[AI / MCP 連携](ai-mcp.md#戦略案を検証する) |
| `RBOT_AI_LONG_REPLAY` | なし | `1` で、上の検証の制限時間を延ばす |
| `RBOT_MULTICAST_ADDR`、`RBOT_MULTICAST_PORT` | `224.0.0.51`、`3001` | [配信の共有](api/runner.md#start_proxy)の宛先 |
