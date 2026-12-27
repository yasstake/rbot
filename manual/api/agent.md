# Agent

[API マニュアル](README.md)

Agent は、売買の判断を書く普通の Python クラスです。継承は要りません。次のメソッドのうち、必要なものだけを書きます。1つもないとエラーになります。

## 1市場用（`back_test`、`dry_run`、`real_run`）

| メソッド | 呼ばれるとき |
|---|---|
| `on_init(self, session)` | 開始時に1回。`session.clock_interval_sec` はここで設定する |
| `on_clock(self, session, clock)` | 設定した秒数ごと。`clock` はマイクロ秒 |
| `on_tick(self, session, side, price, size)` | 市場の約定ごと。`side` は成行を出した側 |
| `on_update(self, session, order)` | 自分の注文の状態が変わったとき、約定したとき |
| `on_account_update(self, session, account)` | 残高が変わったとき |
| `on_backtest_trade(self, trade)` | バックテストだけ。準備中も含む全約定。元の約定 ID を持つ |

```python
class Skeleton:
    def on_init(self, session):
        session.clock_interval_sec = 60 * 60        # 1時間ごと

    def on_clock(self, session, clock):
        pass

    def on_tick(self, session, side, price, size):
        pass

    def on_update(self, session, order):
        if str(order.status) in ("Filled", "PartiallyFilled"):
            print(order.order_side, order.execute_price, order.execute_size)
```

- 開始直後は、売りと買いの気配が決まるまで `on_tick` などを呼びません。ただし、この準備は配信500件で打ち切ります。そのときは `session.last_price` の片方が `0.0` のことがあるので、価格を使う前に `0.0` でないことを確かめてください。
- 1市場の実行では、`on_clock` は約定が届いたときに進みます。約定のない時間が続くと、その間は呼ばれません。
- メソッドの中で例外が起きると、実行はそこで止まります。
- `on_tick` は非常に多く呼ばれます。重い計算は `on_clock` に書くほうが速く動きます。

## 複数市場用（`back_test_multi`、`dry_run_multi`）

`session` の代わりに、市場名から `Session` を引く辞書 `sessions` を受け取ります。引数の対応は[複数市場のバックテスト](../multi-market-backtest.md)の表にあります。

## 使える属性

| 属性 | 意味 |
|---|---|
| `params` | 設定値の辞書か dataclass。実行記録に残り、試した設定の数え分けに使う（0.5.1 より後の版） |
| `required_capabilities` | 必要な[操作名](../markets.md#対応している操作を調べる)の一覧。市場が対応していなければ、始める前にエラーにする |

```python
class BreakoutAgent:
    required_capabilities = ["trade_stream"]

    def __init__(self, bars=30, size="0.001"):
        self.params = {"bars": bars, "size": size}
```

設定値は `params` にまとめておくことを勧めます。実行中に変わる値は入れないでください。

## order の項目

`on_update` などで受け取る注文です。

| 項目 | 意味 |
|---|---|
| `order_id` | 取引所の注文 ID。取消に使う |
| `client_order_id` | rbot が付けた注文 ID |
| `transaction_id` | 約定の ID |
| `symbol` | 銘柄 |
| `status` | `New`、`PartiallyFilled`、`Filled`、`Canceled`、`Rejected`、`PendingNew`、`PendingCancel` など |
| `order_side`、`order_type` | `Buy` / `Sell`、`Limit` / `Market` |
| `order_price`、`order_size` | 注文した価格と数量。成行の価格は 0 |
| `remain_size` | まだ約定していない数量 |
| `execute_price`、`execute_size` | 今回の約定の価格と数量。累計ではない |
| `quote_vol` | 今回の約定の金額 |
| `commission`、`commission_asset` | 手数料と、その通貨 |
| `fee_detail` | 通貨ごとの手数料（実取引） |
| `is_maker` | メーカー側の注文か |
| `create_time`、`update_time` | 注文と更新の時刻（マイクロ秒） |

## trade の項目

`on_backtest_trade` で受け取る約定です: `time`、`order_side`、`price`、`size`、`id`、`status`。
