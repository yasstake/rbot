# 取引所と Market

[API マニュアル](README.md)

## 取引所

```python
from rbot import Binance, Bitbank, Bybit, Hyperliquid

exchange = Bitbank(production=True)
market = exchange.open_market("BTC/JPY")
```

`production` の既定値は `False`（テスト環境）です。公開の市場データを使うときも `True` を指定します。Bitbank にテスト環境はなく、`False` でも本番と同じ場所に接続します。

| 項目 | 意味 |
|---|---|
| `open_market(symbol)` | 市場を開く。[銘柄の指定](../markets.md#銘柄の指定) |
| `capabilities(symbol)` | 対応している操作を、通信せずに調べる。[操作名](../markets.md#対応している操作を調べる) |
| `production` | 本番か |
| `enable_order_with_my_own_risk` | `True` にするまで、すべての注文と取消を拒否する |
| `account` | 口座の残高を取引所に問い合わせる。API キーが必要 |
| `get_open_orders(config)` | 未約定の注文を問い合わせる。API キーが必要 |
| `get_order_status(config, id, by_client)` | 注文を1件問い合わせる。取引所の ID なら `by_client=False` |
| `user_stream_ready`、`user_stream_alive` | 口座配信が使えるか、終わっていないか |

`config` には `market.config` を渡します。

取引所のオブジェクトにも `limit_order`、`market_order`、`cancel_order` がありますが、Agent からは使わないでください。直接呼ぶと、模擬実行でも**実際の注文**になり、二重発注を防ぐ仕組みも働きません。Agent では `session` を使います。

## Market: データの取得

### download(ndays, *, connect_ws=False, force=False, force_archive=False, force_recent=False, verbose=False)

直近 `ndays` 日の約定を取得します。取得を試した日ごとの辞書の一覧を返します（0.5.1 では `None`）。

| 引数 | 意味 |
|---|---|
| `connect_ws` | 配信にもつなぎ、届いた約定を保存し続ける |
| `force` | 保存済みのものも取り直す |
| `force_archive`、`force_recent` | 日ごとのファイルだけ、または直近の約定だけを取り直す |
| `verbose` | 進み具合を表示する |

期間を日付で指定するときは、[`rbot-ai sync`](../data.md#期間を指定する) を使います。

### そのほか

| メソッド | 意味 |
|---|---|
| `verify_data(start, end)` | 保存したファイルを検査する。Binance 現物だけ |
| `repair_data(start, end, *, include_unverified=False)` | 欠けた日と壊れた日を取り直す。Binance 現物だけ。[使い方](../data.md#binance-現物の履歴を検査して直す) |
| `archive_recorded(start=0, end=0, *, force=False, allow_partial=False)` | 記録した配信から日ごとのファイルを作る。[Hyperliquid](../hyperliquid.md#履歴とバックテスト) などで使う |
| `stream_gaps(start=0, end=0)` | 配信が切れていた時間と、その埋め方の一覧。[見方](../data.md#配信が切れていた間の約定) |
| `archive_dates(time_from, time_to)` | バックテストで使える日の一覧（マイクロ秒）。`0, 0` で全部 |

## Market: データを読む

`start_time` と `end_time` は UTC のマイクロ秒です。開始を含み、終了を含みません。結果は Polars の DataFrame です。

| メソッド | 列 |
|---|---|
| `select_trades(start_time, end_time)` | `timestamp`、`order_side`、`price`、`size`、`id` |
| `ohlcv(start_time, end_time, window_sec)` | `timestamp`、`open`、`high`、`low`、`close`、`volume`、`count` |
| `ohlcvv(start_time, end_time, window_sec)` | `ohlcv` の列と、`order_side`、`start_time`、`end_time` |
| `vap(start_time, end_time, price_unit)` | `price`、`buy_volume`、`sell_volume`、`volume` |

pandas を使う場合は `to_pandas()` で変換できます。

**Agent の中では使わないでください。** これらは現在時刻より後の約定も返すので、バックテストで未来の情報を使ってしまいます。Agent では [`session.ohlcv`](session.md#ohlcvinterval-count) を使います。

| 項目 | 意味 |
|---|---|
| `config` | 銘柄の情報。刻み、手数料など（下の表） |
| `start_time`、`end_time` | 保存している約定の範囲 |
| `archive_info`、`db_info` | 日ごとのファイルと、直近の約定の範囲 |

## Market: 今の市場

| 項目 | 意味 |
|---|---|
| `open_market_stream()` | 板と約定の配信につなぐ。`Runner` の実行では自動 |
| `board` | 板。`(bids, asks)` の DataFrame |
| `edge_price` | `(最良の買い, 最良の売り)` |
| `market_stream_ready` | 配信と板が使えるか |
| `market_stream_alive` | 配信が終わっていないか。再接続中は `True` |

## MarketConfig

`market.config` と `MarketCatalog.market(...)` が返します。

| 項目 | 意味 |
|---|---|
| `unified_symbol`、`trade_symbol` | 統一シンボルと、取引所での名前 |
| `price_unit`、`size_unit` | 価格と数量の刻み |
| `min_size`、`min_cost` | 最小の数量と金額 |
| `maker_fee`、`taker_fee` | 手数料率。0.001 は 0.1% |
| `quote_currency` | 損益の通貨 |
| `round_price(price)`、`round_size(size)` | 刻みに合わせて切り捨てる |
| `validate_limit_order(side, price, size)`、`validate_market_order(side, size, reference_price)` | 注文の条件を、通信せずに確かめる |

## MarketCatalog

銘柄の情報を、通信せずに調べます。

| メソッド | 意味 |
|---|---|
| `MarketCatalog.symbols(exchange, kind=None, active_only=True)` | 銘柄の一覧。`kind` は `"spot"` か `"swap"` |
| `MarketCatalog.market(exchange, symbol)` | 1銘柄の `MarketConfig` |
| `MarketCatalog.status(exchange)` | 情報の取得時刻と件数 |
| `MarketCatalog.version()` | 埋め込まれた情報の版 |
