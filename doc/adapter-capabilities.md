# 取引所アダプターの機能宣言

## Pythonから確認する

```python
from rbot import Bitbank, ExchangeConfig

exchange = Bitbank()
config = ExchangeConfig.open_exchange_market("bitbank", "BTC/JPY")
assert exchange.capabilities(config) == exchange.capabilities("BTC/JPY")
entry = exchange.capabilities(config)["client_order_id"]
assert entry["supported"] is False
print(entry["code"], entry["reason"])

class Agent:
    required_capabilities = ["trade_stream", "board_stream"]

    def on_tick(self, session, *args):
        pass
```

照会は組み込みの銘柄一覧とアダプターの実装を調べる。通信、認証、取引所側の取扱状況や口座権限の確認は行わない。
`supported` は対応、`unsupported` は理由が判明している非対応、`unverified` は未確認を表す。後者2つは実行できない。
未登録の文字列は銘柄解決時にエラーになる。取引所、商品種別、統一シンボル、ネイティブIDが一致しない設定は未確認として扱う。

| 操作名 | 用途 |
|---|---|
| `archive`, `recent_trades`, `trades_range`, `klines` | 履歴ファイル、直近約定、期間指定の実約定、ローソク足 |
| `board_snapshot`, `board_stream`, `trade_stream` | 板の取得、板配信、約定配信 |
| `limit_order`, `market_order`, `cancel_order`, `open_orders` | 指値、成行、取消、未約定注文 |
| `client_order_id`, `account`, `user_stream` | 顧客指定注文ID、残高、口座と注文の更新 |
| `swap_quote` | Swap見積もり。既存3社では非対応 |
| `positions`, `funding`, `leverage` | 先物の建玉、資金調達料、レバレッジ設定。既存3社では非対応 |
| `schedule_cancel` | 指定時刻に全注文を取り消す安全装置（Hyperliquid の `scheduleCancel`）。既存3社では非対応 |

`download()` は、アダプターが `archive` や `recent_trades` を非対応（unsupported）と宣言していればその部分を飛ばす。未確認（unverified）の場合はこれまでどおりエラーにする。Runner の dry_run / real_run も、この 2 つは宣言されていれば（対応でも非対応でも）通す。公開アーカイブのない取引所は `market.archive_recorded()` で記録データから日ごとのアーカイブを作れる。

RunnerはAgentが明示した要件を全モードで検査する。通常のDryとBackTestの模擬注文には実発注の要件を追加しない。配信開始とダウンロードに必要な機能、Realの初期同期も通信前に検査する。従来の独自アダプターで機能照会がない場合は、Agentの明示要件がなければ従来どおり動作する。

## 銘柄と注文IDの扱い

- CCXTの現物 `BTC/USDT` と無期限 `BTC/USDT:USDT` は、Bybitでは同じ `BTCUSDT` を使う。商品種別を含めて照合する。既存の履歴ファイル取得はlinearのみで有効。Bybitのinverse、Binanceの現物以外は未確認。
- Pythonの注文の `symbol` とログには統一シンボルを使う。送信、配信経路と既存DBのキーには引き続き `trade_symbol` を使う。Bitbankの `BTC/JPY` は `btc_jpy` に変換する。
- Bitbankで利用者が顧客指定注文IDを渡すと拒否する。Sessionの自動生成分は送信せず、受理応答の取引所注文IDに対応付ける。この対応表はメモリー上にあり、再起動後や応答消失時には復元できない。顧客指定IDが必要なAgentは要件に `client_order_id` を追加する。
- 通常の欠損補完は期間指定の実約定を優先し、利用できない場合はローソク足を使う。実約定を明示した場合は補完に切り替えない。

## 新しい取引所を登録する

登録前に[オフラインのテンプレートと共通注文テスト](adapter-tests.md)で変換処理を確認できる。

1. [読み取り専用のRustサンプル](../modules/rbot_market/examples/read_only.rs) で板の変換を確認する。サンプルは固定データで動き、注文や口座のダミー実装は不要。
2. [銘柄一覧](../modules/rbot_lib/src/common/exchange.json) に接続設定とCCXTの銘柄情報を登録する。ネイティブIDの大文字・小文字を維持する。新しいクレートを作る場合はルートの [Cargo.toml](../Cargo.toml) に追加する。
3. [RestApi](../modules/rbot_lib/src/net/rest.rs) の `capabilities` で確認済みの操作だけを有効にする。市場単位の照会は `Some(config)`、口座全体の照会は `None` を受け取る。読み取り専用なら `Capabilities::new` から始める。`Capabilities::trading` は既存3社の共通発注機能も有効にする。
4. RESTの実処理は `send_*` に実装する。呼び出し側は `get_board_snapshot` や `new_order` など検査済みの入口を使う。既存の自作Rustアダプターは、旧メソッドを上書きしたままにせず `send_*` に移し、引数に `RestDispatch` を追加する。
5. 板と約定を配信する場合は [Bitbankの実装](../exchanges/bitbank/src/market.rs) のように `market_adapter!` と `python_market!` を使う。共通のDB、集計、配信とPython引数を再利用できる。注文機能のある取引所には `python_exchange!` が使える。公開クラスは [Pythonモジュール](../src/lib.rs) の登録一覧に追加する。約定数量が累計か差分か、手数料がどのイベントで通知されるかを確認し、Sessionの回帰テストに追加する。
6. [Rustの共通試験](../modules/rbot_market/tests/capabilities.rs) に固定応答を使ったケースを追加する。板だけの接続は `check_snapshot_adapter` を再利用できる。Python向けに公開したら [wheel試験](../test/offline/test_wheel.py) に独立した期待値を加える。実注文を有効にした検査には通信機能のない試験用アダプターを使う。

```sh
cargo run --frozen -p rbot_market --example read_only
cargo test --frozen -p rbot_market --test capabilities
cargo test --frozen -p rbot_session --lib
```

既存3社の固定応答とwheelの検査手順は [オフラインCI](../.github/workflows/offline-tests.yml) にある。
