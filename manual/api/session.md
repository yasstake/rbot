# Session

[API マニュアル](README.md)

Agent のメソッドに渡される窓口です。`Runner` が作るので、自分で作る必要はありません。`Runner` の戻り値も `Session` で、終わった後の損益や記録を読めます。

## 市場の情報

| 項目 | 意味 |
|---|---|
| `timestamp` | 今の時刻（マイクロ秒）。バックテストでは再生中の時刻 |
| `last_price` | `(買い気配, 売り気配)` |
| `board` | 板。`(bids, asks)` の DataFrame。列は `price`、`size`、`sum`（累計）。**バックテストの判断には使わない**（下の注意） |
| `last_trade_time`、`price_age_sec` | 最後の約定の時刻と、そこからの秒数 |
| `stream_ready` | 配信を受けられているか。バックテストでは常に `True`、`dry_run` と `real_run` では `None`（`market.market_stream_ready` を使う） |
| `execute_mode` | `"Dummy"`（バックテスト）、`"Dry"`、`"Real"` |
| `catalog_version` | 銘柄カタログの版 |

バックテストは過去の板を再生しないので、`board` は普通は空の表です。ただし、同じプロセスで同じ市場の配信も開いていると、**今の板**が返ることがあります。過去の結果に今の情報が混ざるので、バックテストでは `last_price` を使ってください。

### ohlcv(interval, count)

直近の足を最大 `count` 本返します。`interval` は秒で、整数なら何秒でも指定できます。

```python
bars = session.ohlcv(60, 10)
```

列は `timestamp`、`open`、`high`、`low`、`close`、`volume`、`count` です。古い順に並びます。

- 約定のない時間の足はないので、`count` より少ないことがあります。
- 1分足から補った期間では、1分より短い足は粗くなります。

### ohlcvv(interval, count)

買いと売りを分けた足を返します。`ohlcv` の列に `order_side`、`start_time`、`end_time` が加わります。

### vap(start_time, end_time, price_unit)

価格帯ごとの出来高を返します。`price_unit` は価格の幅（整数）です。列は `price`、`buy_volume`、`sell_volume`、`volume` です。バックテストでは、現在時刻以後の約定を含みません。

## 注文

| メソッド | 戻り値 |
|---|---|
| `market_order(side, size)` | 注文の一覧 |
| `limit_order(side, price, size)` | 注文の一覧 |
| `cancel_order(order_id)` | 取消の注文。対象がない、または失敗したときは `None` |
| `expire_order(ttl_sec)` | 出してから `ttl_sec` 秒より古い注文を取り消す。1件でも取消を確認できれば `True` |

```python
from decimal import Decimal

bid, ask = session.last_price
orders = session.limit_order("Buy", Decimal(str(bid)) - 1000, Decimal("0.001"))
session.cancel_order(orders[0].order_id)
```

- 刻みや最小数量に合わない注文は `ValueError` になります。[確かめ方](../markets.md#注文の刻みと最小数量)
- 戻り値だけで約定を判断せず、`on_update` で確かめてください。模擬注文の `position` は、注文を出したコールバックが終わってから変わります。[約定モデル](../backtest-concepts.md#rbot-の約定モデル)は実行の方法で違います。
- `real_run` では、`exchange.enable_order_with_my_own_risk = True` にするまで注文が拒否されます。

| 項目 | 意味 |
|---|---|
| `buy_orders`、`sell_orders` | 未約定の指値注文の一覧 |
| `buy_order_amount`、`sell_order_amount` | 未約定の数量の合計 |
| `limit_buy_count`、`limit_sell_count`、`market_buy_count`、`market_sell_count` | 出した注文の数 |

## 建玉と損益

| 項目 | 意味 |
|---|---|
| `position` | この実行で作った建玉。買いが正、売りが負。取引所の口座の残高ではない |
| `profit` | 確定した損益。手数料を引く前 |
| `total_profit` | 確定した損益。手数料を引いた後 |
| `fees_by_currency` | 実取引で受け取った、通貨ごとの手数料 |
| `account` | 残高。模擬では0から始まる仮の増減、実取引では口座の残高 |

`profit` と `total_profit` は残った建玉を評価しません。単位は決済通貨です。

## 設定と記録

| 項目 | 意味 |
|---|---|
| `clock_interval_sec` | `on_clock` の間隔（秒）。`on_init` で設定する |
| `log_indicator(name, value)` | 自分の指標を記録する。後で `session.log[name]` で読む |
| `print(text)` | 時刻を付けて、Agent のメッセージとして残す |
| `message` | `print` で残したメッセージの一覧 |
| `log` | [Logger](logger.md) |
| `run_info` | 実行の記録。`run_info["result"]` に結果がある（0.5.1 より後の版）。[項目の一覧](../run-records.md#残る記録) |

## 実取引だけで使うもの

`pending_order_ids`、`pending_cancel_ids`、`order_recovery`、`reconcile_orders()`、`resolve_pending_order(...)` があります。使い方は[実注文の管理と復旧](../real-orders.md)を見てください。
