# 複数市場の模擬実行

[目次](README.md)

`Runner.dry_run_multi` は、[back_test_multi](multi-market-backtest.md) 用の Agent を、書き換えずにライブの相場と模擬注文で動かす。バックテストの結果が、実際の配信の遅れや途切れの中でも成り立つかを確かめる。

実注文は送らず、API キーも使わない。複数市場の実注文（real_run_multi）、UDP 経由の配信（`client=True`）、MCP からの起動には対応していない。

```python
from rbot import Binance, Bitbank, Runner

bitbank, binance = Bitbank(production=True), Binance(production=True)
runner = Runner()
sessions = runner.dry_run_multi(
    markets={"bitbank": (bitbank, bitbank.open_market("BTC/JPY")),
             "binance": (binance, binance.open_market("BTC/JPY"))},
    agent=SpreadAgent(),          # back_test_multi と同じもの
    execute_time=3600,            # 秒。0 は止めるまで
    order_latency_ms=300)
print(sessions["bitbank"].total_profit, runner.feed_stats)
```

すぐ動かせる例は [example_multi.py](../python/rbot/ai/example_multi.py) にある。`python example_multi.py live 600` で、同じ Agent を公開データで10分間動かす。

## 引数

`order_latency_ms`、`cap_to_trade_volume`、`max_price_age_sec`、`market_order_price_slip` は [back_test_multi の約定モデル](multi-market-backtest.md#約定モデル) と同じ意味で、既定値も同じ。

| 引数 | 既定値 | 意味 |
|---|---|---|
| `execute_time` | 0 | 全市場の気配がそろってから動かす秒数。0 は止めるまで。0 以外では、この秒数と10分の長いほうまで待っても気配がそろわなければエラーになる |
| `clock_delay_ms` | 500 | `on_clock` の前に、遅れて届く約定を待つ最大の時間 |
| `no_download` | False | True なら、開始時の過去データの取得を省く。保存済みの約定は足に使うが、不足分は取得しない |
| `verbose` | True | 60秒ごとの配信の状態と、終了時の集計を表示する |
| `log_memory` | True | 注文と残高の記録をメモリに残す |
| `log_file` | None | 市場ごとにログを保存する。`run.log` は `run-<市場名>.log` になる |
| `record`、`note` | True、None | [実行記録](run-records.md)に残すか、とメモ |

## back_test_multi との違い

| 項目 | `back_test_multi` | `dry_run_multi` |
|---|---|---|
| 約定の順序 | 約定時刻順 | 届いた順 |
| `session.timestamp`、`price_age_sec` | 合流後の約定時刻が基準 | この PC の時刻が基準 |
| 注文が届く時刻 | 約定時刻 + 遅延 | この PC の時刻 + 遅延 |
| `on_clock` | 約定が時刻をまたいだとき | 約定がなくても進む |
| 最初の気配 | 約定だけから決める。500約定でそろわなければエラー | 約定か板の最良気配から決める。そろうまで待ち、60秒ごとに市場名を表示する |
| `on_backtest_trade` | 呼ぶ | 呼ばない |

注文は、取引所に届く時刻より後に成立した約定でだけ約定する。遅れて届いた古い約定では約定しない。`session.last_trade_time` は取引所が付けた時刻。板の気配で始めた市場では、最初の約定が届くまで 0 で、`price_age_sec` は非常に大きな値になる。

`on_clock` は、全市場でその時刻以後の約定が届くか、`clock_delay_ms` が過ぎると呼ばれる。中では `session.timestamp` と足がその時刻のものになり、作りかけの足は見えない。注文は実際に呼ばれた時刻に出したものとして扱う。`last_price` は受け取った最新の値を返す。Agent の処理が遅れて複数の時刻が過ぎたときは、最後の時刻だけを呼ぶ。

## 配信の途切れ

切断された市場では `session.stream_ready` が False になり、新規注文は `ValueError` になる。取消は受け付ける。`on_clock` は動き続けるので、Agent は反対側の市場で対応できる。バックテストでは常に True、`dry_run` と `real_run` では None（`market.market_stream_ready` を使う）。

途切れた間の約定は Agent に届かず、模擬注文にも反映されない。足は、つなぎ直した後に[取り直した約定](data.md#配信が切れていた間の約定)で埋まる。再接続しない終わり方をした場合は、市場名を示すエラーで止まる。

## 終了と集計

`execute_time` の経過か Ctrl-C で終わり、どちらも `sessions` を返す。Agent の例外はそのまま送出する。

`runner.feed_stats` は、市場ごとに次の値を返す。

| 項目 | 意味 |
|---|---|
| `trades` | 受け取った約定の件数 |
| `lag_ms_p50`、`lag_ms_p99` | 約定時刻から受信までの時間（ミリ秒）の中央値と99パーセンタイル |
| `late_trades` | その時刻の `on_clock` を呼んだ後に届いた、古い約定の件数。多ければ `clock_delay_ms` を延ばす |
| `outages`、`outage_sec` | 途切れた回数と合計秒数 |

次の場合は、`verbose` に関係なく終了時に警告を表示する。

- 遅れの中央値が負: PC の時計が遅れている。時刻を合わせてからやり直す。
- Agent の処理が `order_latency_ms` を超えた: 実際には注文の送信がその分遅れる。処理時間は注文の到着時刻に含めていない。

## 結果の読み方

板の厚み、指値の待ち行列、自分の注文による価格への影響、残高不足、送金、資金調達料は `back_test_multi` と同じく再現しない。フォワードで利益が出ても、実際の約定は保証されない。

同じ銘柄の本番とテストネットは、配信を区別できないため一緒に指定できない。同じプロセスの別の場所で両方を開くことも避ける。
