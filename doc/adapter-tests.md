# 新しい取引所をオフラインで試す

## 現物の板を読み込む

リポジトリのルートで、Rust の依存関係を取得済みの環境から実行する。

```sh
python3 scripts/new_exchange.py demo_spot --symbol ETH/USDT --native eth_USDT
cargo test --frozen -p rbot_market --example demo_spot
cargo run --frozen -p rbot_market --example demo_spot
```

生成するファイルは `modules/rbot_market/examples/demo_spot.rs` のみ。既存ファイルの上書きや本番への登録は行わない。シンボルには CCXT の現物形式を使い、取引所固有の ID は大文字・小文字を維持する。例の ID と価格・数量の刻みは架空の値で、銘柄の実在性は検証しない。

生成したファイルの `snapshot()` に固定応答を読み込む変換処理を書き、`market()` の取引条件を合わせる。[共通部分](../modules/rbot_market/examples/support/spot.rs)が板の検証と機能宣言を担当する。板取得以外は未確認のままにする。実際に接続する際は[登録手順](adapter-capabilities.md)を参照する。

## 注文機能のある取引所を検査する

1. 各クレートの `src/lib.rs` に `#[cfg(test)] mod order_tests;` を追加する。
2. [Bybit の例](../exchanges/bybit/src/order_tests.rs)に沿って取引所名、CCXT シンボル、顧客指定 ID の対応有無、固定応答のパスを定義する。`capabilities` と `decode` は実際の機能宣言と注文変換処理を呼ぶ。
3. [固定応答の例](../exchanges/bybit/tests/orders.json)と同じケース名で架空の注文を用意する。数量 1 の注文が 0.4 約定してから取り消された場合、約定済みの 0.4 が残ることを確認する。
4. [共通テスト](../exchanges/tests/order_contract.rs)を読み込む。新しいクレートはオフライン CI の対象にも追加する。

```sh
cargo test --frozen -p binance -p bitbank -p bybit --lib order_tests::suite
cargo test --frozen -p rbot_session --lib
python3 -I test/offline/test_new_exchange.py
```

発注・照会・取消の送信は模擬処理に限定する。入力不正や未対応操作では送信がゼロ件、発注応答の消失時には送信が一度だけであることを検査する。実際の HTTP 認証や取引所側の受理は検証範囲外。

Session では、Bybit と Bitbank の累計約定数量が 0.4 から 1.0 に増えたら追加分は 0.6 になる。Binance の差分通知では 0.4 と 0.6 をそのまま加算する。取引所名の表記が変わっても結果と手数料が一致することを[回帰テスト](../modules/rbot_session/src/session/order_regression.rs)で確認する。
