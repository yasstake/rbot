# 取引所アクセスキーの設定方法

キーが必要なのは、口座情報の取得と実注文だけ。データの取得、バックテスト、`dry_run`、`dry_run_multi` には不要。

## 設定ファイル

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
