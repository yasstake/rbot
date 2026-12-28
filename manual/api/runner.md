# Runner

[API マニュアル](README.md)

Agent を動かすクラスです。引数はすべて名前付きで渡します。

```python
from rbot import Runner

runner = Runner()
```

| メソッド | 市場 | データ | 注文 |
|---|---|---|---|
| [`back_test`](#back_test) | 1つ | 保存した約定 | 模擬 |
| [`back_test_multi`](#back_test_multi) | 複数 | 保存した約定 | 模擬 |
| [`dry_run`](#dry_run) | 1つ | 今の配信 | 模擬 |
| [`dry_run_multi`](#dry_run_multi) | 複数 | 今の配信 | 模擬 |
| [`real_run`](#real_run) | 1つ | 今の配信 | **実際の注文** |

## 共通の引数

| 引数 | 意味 |
|---|---|
| `exchange`、`market` | [取引所と市場](market.md)。1市場用 |
| `markets` | `{"名前": (exchange, market)}` の辞書。複数市場用 |
| `agent` | [Agent](agent.md) のオブジェクト |
| `execute_time` | 動かす秒数。0 は制限なし。バックテストでは再生中の時間で数える |
| `verbose` | 進み具合を表示する |
| `log_memory` | 注文の記録をメモリに残す。`False` だと `session.log.orders` は空になる |
| `log_file` | 記録を保存するファイル。`.log` がなければ付ける。複数市場では市場ごとに分かれる |
| `record`、`note` | [実行記録](../run-records.md)に残すか、とメモ。※ |

※ は 0.5.1 より後の版だけで使えます。複数市場の `log_file` も同じです。

## back_test

```text
back_test(*, exchange, market, agent, start_time=0, end_time=0, execute_time=0,
          verbose=False, log_memory=True, log_file=None, catalog_version=None,
          evaluate_from=0, record=True, note=None, market_order_price_slip=None) -> Session
```

| 引数 | 意味 |
|---|---|
| `start_time`、`end_time` | UTC のマイクロ秒。0 は保存済みの最初、または最後の日。**触れた日は丸ごと再生する**ので、0時ちょうどの `end_time` はその日を加える |
| `catalog_version` | 銘柄カタログがこの版でなければエラーにする |
| `evaluate_from` ※ | この時刻の前後に分けた成績も `run_info["result"]["periods"]` に入れる |
| `market_order_price_slip` ※ | 成行を不利にする値幅。率ではなく価格の差で、0以上。`None` はカタログの値（価格の刻みの2倍）。[計算と使い方](../backtest-concepts.md#成行の価格とスリッページ) |

保存していない日は飛ばして `UserWarning` を出します。期間に1日も保存がない、またはファイルを読めないときはエラーになります。

## back_test_multi

```text
back_test_multi(*, markets, agent, start_time, end_time, execute_time=0, verbose=False,
                log_memory=True, order_latency_ms=100, cap_to_trade_volume=True,
                max_price_age_sec=0.0, catalog_version=None, log_file=None,
                evaluate_from=0, record=True, note=None,
                market_order_price_slip=None) -> dict[str, Session]
```

`start_time` と `end_time` は必須で、`end_time` ちょうどは**含みません**（`back_test` と違い、指定した時刻で切ります）。全市場に全部の日のデータが必要です。`market_order_price_slip` ※ は `{"BTC/JPY": 5}` のように市場名の辞書で渡します。ほかの引数は[複数市場のバックテスト](../multi-market-backtest.md#約定モデル)にあります。

## dry_run

```text
dry_run(*, exchange, market, agent, log_memory=False, execute_time=0, verbose=False,
        log_file=None, client=False, no_download=False, record=True, note=None,
        proxy_timeout=10) -> Session
```

| 引数 | 意味 |
|---|---|
| `no_download` | `True` なら、開始時に過去の約定を取得しない。市場の配信には接続する |
| `client` | `True` なら、取引所ではなく、同じ PC の [`start_proxy`](#start_proxy) から配信を受ける |
| `proxy_timeout` ※ | `client=True` のとき、配信元、またはその市場の受信が止まってから、エラーで終わるまでの秒数。`0` なら待ち続ける。それ以外は3以上。[詳しく](../streaming-mode.md#配信元が止まったとき) |

## dry_run_multi

```text
dry_run_multi(*, markets, agent, execute_time=0, order_latency_ms=100,
              cap_to_trade_volume=True, max_price_age_sec=0.0, clock_delay_ms=500,
              no_download=False, verbose=True, log_memory=True, log_file=None,
              record=True, note=None, market_order_price_slip=None) -> dict[str, Session]
```

引数、バックテストとの違い、終了後の `runner.feed_stats` は[複数市場の模擬実行](../multi-market-dry-run.md)にあります。

## real_run

```text
real_run(*, exchange, market, agent, log_memory=False, execute_time=0, verbose=False,
         log_file=None, client=False, no_download=False, record=True, note=None,
         proxy_timeout=10) -> Session
```

> **実際の注文を出し、実際のお金が動きます。** 先に `back_test` と `dry_run` で確かめ、[実取引を始める前に](../07-real-run.md)を読んでください。実際の取引所での注文の成立と取消は、まだ検証していません。

引数は `dry_run` と同じです。API キーが必要で、`exchange.enable_order_with_my_own_risk = True` にするまで注文は拒否されます。環境変数 [`RBOT_PUBLIC_ONLY`](../configuration.md#実注文を禁止する) を設定したプロセスでは、始める前に `RuntimeError` になります。

## start_proxy

受け取った配信を、同じ PC の中のほかのプロセスに配ります。先に市場の配信を開いてください。Ctrl-C で止めるまで動き続けます。受け取る側では、`dry_run` に `client=True` を渡します。

> **0.5.1 までの版では、約定をボットに配りません。** 直した版はまだ公開していません。

目的、使い方、弱点は[配信モード](../streaming-mode.md)にあります。配信先は `RBOT_MULTICAST_ADDR` と `RBOT_MULTICAST_PORT` で変えられます。板は `127.0.0.1:8080` で配ります。この番号は変えられず、使用中ならエラーになり、何も配りません。

受け取る側の `production` が配信と違うと、受け取る側がエラーで終わります。両方で同じ版の rbot を使ってください。
