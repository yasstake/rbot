# 複数市場のバックテスト

`Runner.back_test_multi` は、複数の市場の約定を時刻順に合流させて一つの Agent に渡す。取引所をまたぐ価格差の検証に使う。同じ Agent は [dry_run_multi](multi-market-dry-run.md) で、ライブの相場と模擬注文でも動く。複数市場の実注文には対応していない。

`back_test`、`dry_run`、`real_run` 用の Agent は変わらない。起動方法によって Agent の書き方が決まる。

| コールバック | `back_test` など | `back_test_multi`、`dry_run_multi` |
|---|---|---|
| `on_init` | `(session)` | `(sessions)` |
| `on_clock` | `(session, clock)` | `(sessions, clock)` |
| `on_tick` | `(session, side, price, size)` | `(sessions, name, side, price, size)` |
| `on_update` | `(session, order)` | `(sessions, name, order)` |
| `on_account_update` | `(session, account)` | `(sessions, name, account)` |
| `on_backtest_trade` | `(trade)` | `(name, trade)` |

`sessions` は市場名から `Session` を引く辞書。引数が合わない Agent は再生前にエラーになる。`on_init` と `on_clock` は引数の数が同じなので、第1引数の名前が `session` のものも旧形式とみなして止める。

```python
from datetime import datetime, timezone
from decimal import Decimal
from rbot import Bitbank, Bybit, Runner

class SpreadAgent:
    def on_init(self, sessions):
        for session in sessions.values():
            session.clock_interval_sec = 60

    def on_tick(self, sessions, name, side, price, size):
        a, b = sessions["bitbank"], sessions["bybit"]
        if max(a.price_age_sec, b.price_age_sec) > 5:
            return                       # どちらかの価格が古い
        bid, ask = a.last_price
        ...                              # a.market_order("Sell", Decimal("0.01")) など

us = lambda *ymd: int(datetime(*ymd, tzinfo=timezone.utc).timestamp() * 1_000_000)
bitbank, bybit = Bitbank(production=True), Bybit(production=True)
sessions = Runner().back_test_multi(
    markets={
        "bitbank": (bitbank, bitbank.open_market("BTC/JPY")),
        "bybit": (bybit, bybit.open_market("BTC/USDT:USDT")),
    },
    agent=SpreadAgent(), start_time=us(2026, 12, 3), end_time=us(2026, 12, 5))
print(sessions["bitbank"].total_profit, sessions["bybit"].total_profit)
```

## 時刻とデータ

- 期間は `start_time` 以上 `end_time` 未満。両方必須。期間内の UTC の各日のアーカイブが全市場にそろっていなければ、足りない日と取得コマンドを示して開始前に止まる。`back_test` は日単位で再生するが、こちらは指定時刻で切る。
- 同時刻の約定は `markets` に書いた順に渡す。同じ入力なら結果も同じになる。
- すべての `Session` の `timestamp` は合流後の時刻に進む。`last_trade_time` と `price_age_sec` で、その市場の最終約定からの経過を確認できる。
- `on_clock` は全市場で共通。間隔は `on_init` で `clock_interval_sec` に設定し、市場ごとに違う値は指定できない。呼ばれた時点で、その時刻より前の約定はすべて反映済み。
- `ohlcv`、`ohlcvv`、`vap` は現在時刻以後の約定を含まない。`back_test` も同じ。
- 約定のない分の足は `ohlcv` に含まれない。取引の少ない市場では指定した本数より少なくなるので、本数がそろうのを待つ戦略はほとんど判断しなくなる。
- 全市場で売り気配と買い気配の初期値が得られるまでは、`on_tick` などを呼ばない。`back_test` と同じく、売り約定が1件あれば両方の気配が決まる（買い気配はその価格、売り気配は1刻み上）。買い約定だけでは買い気配が決まらないため、最初の500約定がすべて買いの市場があれば、市場名を示すエラーで止まる。
- `on_init` で出した注文は、この準備中にも約定する。残高にはその時点で反映し、`on_update` と `on_account_update` は準備が終わった時にまとめて呼ぶ。約定の時刻は `order.update_time` で分かる。

## 約定モデル

| 引数 | 既定値 | 意味 |
|---|---|---|
| `order_latency_ms` | 100 | 注文と取消が取引所に届くまでの時間 |
| `cap_to_trade_volume` | True | 成行の約定を、到着後の約定の数量までに制限する |
| `market_order_price_slip` | None | 成行を不利にする値幅を市場ごとに指定する。`{"BTC/JPY": 5}` の形で、率ではなく価格の差。指定しない市場はカタログの値（価格の刻みの2倍） |
| `max_price_age_sec` | 0 | 最終約定がこれより古い市場への新規注文を `ValueError` で拒否する。0 は無効 |
| `log_file` | None | 市場ごとにログを保存する。`run.log` は `run-<市場名>.log` になる |
| `evaluate_from` | 0 | この時刻の前後に分けた成績も記録する |
| `record`、`note` | True、None | [実行記録](run-records.md)に残すか、とメモ |

成行は到着後に同じ方向の約定が出たときに、その価格と `market_order_price_slip` で約定する。買いは買い約定だけを使う。残りは次の約定へ繰り越す。`market_order` の戻り値は `New` で、約定は `on_update` で受け取る。指値は到着した次の約定から対象になる。取消が届く前に約定することもある。成行の未約定の残りと、まだ届いていない注文も取り消せる。一つの約定の数量を、自分の成行と指値で二重に使わない（`cap_to_trade_volume=False` では成行は約定の数量を超えて全量約定し、指値は残った数量だけ約定する）。

`order_latency_ms=0, cap_to_trade_volume=False` にすると `back_test` と同じ約定になる。

次は再現しない。結果は概算として扱う。

- 板の厚み、指値の待ち行列、自分の注文による価格への影響
- 残高不足による拒否、取引所間の送金、無期限の資金調達料、借入費用
- 通貨換算。損益は市場ごとの決済通貨建てで、合算は利用者が換算する

すぐ動かせる例は [example_multi.py](../python/rbot/ai/example_multi.py) にある。計算式と該当するコードは [約定モデルの内部](fill-model.md) にある。AI には get_capabilities がこの例と `Runner.back_test_multi` の docstring を返すので、引数や約定モデルを変えたら docstring も直す。

AI と MCP から使う場合は [全ティックを使うローカル MCP](ai-ticks.md) の「2つの市場を比べる」を参照。

## 過去の back_test の結果への影響

以前の版では、分の途中（`on_tick` など）で `session.ohlcv` または `session.ohlcvv` から60秒の倍数の足を取ると、最後の足にその1分の残りの約定、つまり未来の約定が含まれていた。`session.vap` も終了時刻に未来や 0 を指定すると同様だった。いずれも修正済み。

該当する Agent のバックテストは実際より良い結果だった可能性があるため、再計算して比べ直す。あわせて次の動作も変わる。

- `on_clock` で60秒の倍数以外の足を取ると、直前の約定まで含む。以前は最後の1約定が抜けていた。
- 同じ市場の足を繰り返し取ると、データの最後の約定が重複して数えられ、最後の足の出来高と件数が増えることがあった。これも修正済み。
- `ohlcv` の最初の足は、足の長さの区切りから始まる。0.5.1 までは分の区切りから始めていたため、`session.ohlcv` で60秒の倍数以外の足を取ると、`count` より古い足が先頭に付くことがあった。`market.ohlcv` に区切りの途中の開始時刻を渡すと、1分より長い最初の足から約定が欠けることもあった。最後の足は変わらない。足の先頭や全体を使う Agent は再計算して比べ直す。`ohlcvv` は以前から正しい。
- `market.ohlcv` と `market.ohlcvv` は、分の途中の終了時刻をそのまま守る。以前はその1分の終わりまで含んでいた。
