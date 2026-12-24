# rbot

Rust と Python で動作する暗号資産の取引フレームワークです。個々の約定を再生するバックテスト、仮想取引（Dry）、実取引（Real）に対応しています。

## インストール

[uv](https://docs.astral.sh/uv/getting-started/installation/) があれば、次の1行で `rbot-ai` コマンドと MCP サーバーが入ります。仮想環境の作成も Rust も不要で、Python 3.12 がなければ uv が用意します。

```sh
uv tool install --python 3.12 --find-links https://github.com/yasstake/rbot/releases/expanded_assets/v0.5.0a2 rbot==0.5.0a2
```

続けて `rbot-ai mcp_config` を実行すると、AI アプリへの登録手順が表示されます。Claude Code なら `rbot-ai mcp_config claude-code | sh` で登録まで終わります（macOS・Linux）。`rbot-ai` が見つからないときは `uv tool update-shell` を実行し、ターミナルを開き直します。

Python のプログラムや Jupyter から `import rbot` で使う場合は、仮想環境に pip で入れます。

```sh
python -m venv .venv
. .venv/bin/activate        # Windows の PowerShell では .venv\Scripts\Activate.ps1
python -m pip install --find-links https://github.com/yasstake/rbot/releases/expanded_assets/v0.5.0a2 rbot==0.5.0a2
```

0.5.0a2 はアルファ版で、PyPI ではなく [GitHub Release](https://github.com/yasstake/rbot/releases) から配布します。`--find-links` とバージョンを省略すると、PyPI の安定版（0.3 系）が入ります。

ビルド済みの対応環境は macOS（Apple Silicon）、Linux x86_64、Windows x64 です。それ以外（Intel Mac など）ではソース配布物が使われ、Rust のビルド環境が必要になります。MCP サーバーには Python 3.10 以上が必要です。ほかのバージョンを使うときは、URL とバージョンの両方を変更します。

開発中のソースから入れる場合は Python 3.12 と Rust を用意し、リポジトリのルートで `python -m pip install .` を実行します。

[開発者向けのビルド・検査・公開手順](doc/release.md)

[全ティックを使うローカル MCP の導入・分析・戦略検証](doc/ai-ticks.md)

[銘柄情報の確認と埋め込み JSON の更新手順](doc/market-catalog.md)

[Binance 現物の約定履歴の検査と再ダウンロード](doc/archive-repair.md)

## 0.4 系の変更点

### Change:
	OHLCVのTimestampの型をi64からDateTimeへ変更(->Agentに影響あり）
	約定ログの保存方式をSQLiteからparquetへ変更（ファイルサイズが５分の１へ縮小）
	旧 SQLite 形式の約定ログは日次 Parquet として再取得してください。既存の Parquet の検査手順は上記リンクを参照してください。
	DownloadとBackテストにProgressBarを導入


### Fix:
	#244 立ち上げ直後に最初のTickでon_clockがよびだされていたのを修正
	#255 Session.ohlcvで指定した本数よりも多く足が計算されていたのを修正。
	
### 実行モードと取引所の対応状況

| モード | オフラインで自動検証した範囲 |
|---|---|
| BackTest | 固定ティックによる部分約定、取消、決済、手数料、足の境界 |
| Dry | テスト用の板での成行約定、指値と取消、実注文の遮断、仮想残高の参照 |
| Real | テスト用の取引所で発注許可の切替、注文・取消の呼び出し、口座更新、未約定注文の同期失敗 |

下表はコード上の対応範囲。3社とも発注と取消が初期状態で拒否されることをPythonで自動検証している。実際の取引所への接続、注文成立、取消完了、口座通知の受信は今回のテストでは未検証。

| 取引所 | 履歴取得と欠損補完 | 指値・成行 | 取消 | 口座取得・更新 |
|---|---|---|---|---|
| Bybit | linearのアーカイブ、現物とlinearのローソク足補完。期間指定の約定取得は未対応 | 実装あり | 実装あり | UNIFIEDの残高取得、ストリーム処理あり |
| Binance | アーカイブ、過去の約定から補完。ローソク足による補完は未対応 | 実装あり | 実装あり | 現物口座取得、ストリーム処理あり |
| Bitbank | 日別JSON、ローソク足から補完。期間指定の約定取得は未対応 | 実装あり。顧客指定注文IDは未対応 | 実装あり | 資産取得、ストリーム処理あり |

- **Bitbankの `production=False` でもREST接続先は本番と同じ。** 発注許可を有効にした実注文テストには使わないこと。顧客指定注文IDでセッションの注文を識別する処理にも制約がある。
- Realの注文状態はSQLiteに保存される。口座ごとに固定の `RBOT_ORDER_ACCOUNT` を使い、再起動時も保存先を変えないこと。未確認注文がある間は新規発注を停止する。[再起動と手動復旧の手順](doc/order-lifecycle.md#再起動と保存先)を参照。
- Session経由の実注文と取消にはRealモードと取引所の `enable_order_with_my_own_risk=True` が必要。独自の取引所アダプターもこの真偽値を公開すること。Agentが取引所オブジェクトを直接呼ぶとSessionのモード判定は適用されない。
- `no_download=True` はDryとRealの起動時の履歴ダウンロードを省略する。市場ストリームへの接続は行う。完全にオフラインでの検証手順は [Offline trading tests](.github/workflows/offline-tests.yml) を参照。
- Rustから直接呼ぶ場合、`Session::new` は初期同期の失敗を伝えるため `PyResult<Session>` を返す。Pythonでは例外として受け取れる。

### 通信前に対応機能を調べる

```python
from rbot import Bybit, Bitbank

spot = Bybit().capabilities("BTC/USDT")
perpetual = Bybit().capabilities("BTC/USDT:USDT")
print(spot["archive"], perpetual["archive"])
print(Bitbank().capabilities("BTC/JPY")["client_order_id"])
```

銘柄指定にはCCXTの統一シンボルを使う。既存の `MarketConfig` も渡せる。
機能照会はローカルの定義を参照する。対応表示だけでは発注は許可されない。
Bybitの現物は無期限とアーカイブのURLを区別できないため、履歴ファイルの取得を拒否する。
現物のDry・Realで配信だけを使う場合は `no_download=True` を指定する。

[機能一覧、Agentの事前検査、新しい取引所の登録手順](doc/adapter-capabilities.md)

### the execution sample

In the backtest mode, you can run with Jupyter notebook. So, you can make such analysis below. This example is provided in the github, which can be executed on the Google colab!! Please try.

[sample1: basil bot](https://github.com/yasstake/rusty-bot/blob/main/tutorial/basilbot/basilbot_backtest.ipynb)
[sample2: breakout bot](https://github.com/yasstake/rusty-bot/blob/main/tutorial/channel_breakout/breakout_agent.ipynb)

![backtest sample](https://github.com/yasstake/rbot/blob/87fff10f16b364816f4c6281a07e0bc7d338e486/img/backtest_sample.png?raw=true)




## Architecture

The only you have to make is `Agent`. The other class will support you Agent will work.

* `Session` will provide abstruction layer to the Market. Agent only interact with `Session` for ordering, fetching market information and current order status.
* `Market` is the API and DB wrapper for each trading pair in the exchange. At this version `Bybit` and `Biannce` exchange are supportd.
* `Runner` makes session to run `back_test`, `dry_run` or `real_run`.
* `Logger` stores the result of execution. That provide the result in polars `DataFrame`.

![architecture](https://github.com/yasstake/rbot/blob/87fff10f16b364816f4c6281a07e0bc7d338e486/img/rbot_outline.png?raw=true)

## download historical data


### create market object
```python
from rbot import Bybit, BybitConfig
exchange = Bybit(production=True)

config = BybitConfig.BTCUSDT          # use BTC/USDT pair
market = exchange.open_market(config) 
```

you can find the locatin of data base.
```python
market.file_name
```

In case you want to alter the location of db, you can specify the path by environment variable `RBOT_DB_ROOT`.

### enable order

Ordering is disabled by default. You can enable it by setting `enable_order_with_my_own_risk` to `True`.
```python
exchange.enable_order_with_my_own_risk = True
```


### download archive data

```python
market.download_archive(
    ndays=1,        # specify from past days
    force=False,    # if false, the cache data will be used.
    verbose=True    # verbose to print download progress.
)
```

### get OHLCV data

```python
ohlcv = market.ohlcv(
    start_time=0,           # start time in unix timestamp(microseconds)
    end_time=0,             # end time in unix timestamp(microseconds)
    window_sec=60           # ohlc bar window size in seconds
)
```
The OHLCV data is a polars data frames with the following columns:
* timestamp (in asc order)
* open
* high
* low
* close
* volume (sum of volume in order size)
* count (number of ticks)

if you want to use it as pandas dataframe, you can convert it by the following code.
```python
pandas_df = ohlcv.to_pandas(use_pyarrow_extension_array=True)
```


## Creating skelton bot 

You can make Bot class with any kind of names. Only rules is you must implement `on_init`, `on_tick`, `on_clock`, and `on_update`, if you want to recieve such event(It is not necessary to implement all of them).

Each method receives `session` object. You can use it to get market information, place order, cancel order, etc.

##### Example:
```python
class SkeltonAgent:      # you can use any names for trading bot agent / クラス名は任意です
    def on_init(self, session):
        """
        Bot initialization process. Bot initialization time. Called once at the start of the bot.
        It is best place to seting up session.clock_interval_sec which is interval of on_clock call.
        Args:
            session: Session class 
        """
        session.clock_interval_sec = 60 * 60 * 1        # 1時間ごとにon_clockを呼び出す

    def on_tick(self, session, side, price, size):
        """
        If you implement this method, you can receive all tick data from exchange.
        Args:
            session: Session object (that can be used to order and get market information)
            side: "Sell" or "Order"
            price: executed price of tick
            size: executed size of the tick
        """
        pass

    def on_clock(self, session, clock):
        """
        If you implement this method and seting up session.clock_interval_sec, 
        you can receive clock event in specified interval.
        Args:
            session: Session object(that can be used to order or get market information) 
            clock: Unix time stamp in micro seconds.
        """
        pass

    def on_update(self, session, updated_order):
        """
        If your order's status is changed, this method is called.
        Args:
            session: Session object
            updated_order: Updated order
        """
        pass
```
----


### Session API
In your `on_init`, `on_tick`, `on_clock`, and `on_update`, you can use `session` object to get market information, place order, cancel order, etc.

#### OHLCV data
```python
ohlcv = session.ohlcv(
    interval=60,        # ohlc bar window size in seconds
    count=10,           # number of bars to generate
)
```

The OHLCV data is a polars data frames with the following columns:
* timestamp (in asc order)
* open
* high
* low
* close
* volume (sum of volume in order size)
* count (number of ticks)


### order book
```python
bid, ask = session.board
```
`bid`, `ask` are polars dataframes with the following columns:
* price: price of the order
* size: size of the order
* sum: cumulative size of the order


### place order
#### market order
```python
size = 0.001
market_order = session.market_order("BUY", size)
```

### limit order

```python
price = 50000.0
size = 0.001
sell_limit_order = session.limit_order("SELL", price, size)
```

### cancel order
```python
cancelled_order =session.cancel_order(config, id_to_cancel)
```


### order queue status
You can get the order queue status(Limit orders that is not fullfied)
```python
buy_orders = session.buy_orders
sell_orders = session.sell_orders
```

### expire order
Expire the order in the order queue.
```python
expire_time = 60 * 60   # expire older than 1H
session.expire_order(expire_time)
```

### position
calculate psudo-position from the session starts.
```python
position = session.position
```

---

## Running bot

You can run Agent without modification in three modes; `backtest`, `dry_run`, and `production`.


### backtest

```python
from rbot import Runner

agent = SkeltonAgent()
runner = Runner()

session = runner.back_test(
                exchange=exchange,  # exchange object
                market=market,    # market object
                agent=agent,      # agent object
                start_time=0,    # start time in unix timestamp(microseconds)` 0 means from the beginig of DB
                end_time=0,      # end time in unix timestamp(microseconds) 0 means to the end of the DB
                verbose=True     # verbose to print progress.
            )
```

### backtest on several markets

`runner.back_test_multi` replays trades of several markets in time order for one agent, for example to compare two exchanges. Its callbacks take a dict of sessions, so agents written for `back_test` must be ported. See [複数市場のバックテスト](doc/multi-market-backtest.md).

### dry run
```python
from rbot import Runner

agent = SkeltonAgent()
runner = Runner()

session = runner.dry_run(
                exchange=exchange,  # exchange object
                market=market,    # market object
                agent=agent,      # agent object
                execute_time = 60,  # Time(Seconds) to execute
                verbose=True     # verbose to print progress.
            )
```

### real run(production)

```python
from rbot import Runner

agent = SkeltonAgent()
runner = Runner()

session = runner.real_run(
                exchange=exchange,  # exchange object
                market=market,    # market object
                agent=agent,      # agent object
                #execute_time = 60,  # execute time, if not set, it runs forever
                verbose=True,
                log_file="skelton_bot.log"
            )
```

---
## analize bot performance

you can get orders dataframe list by `session.orders`.

* log_id	
* symbol	
* update_time	
* create_time	
* status	
* order_id	
* client_order_id	
* order_side	
* order_type	
* order_price	
* order_size	
* remain_size	
* transaction_id	
* execute_price	
* execute_size	
* quote_vol	
* commission	
* commission_asset	
* is_maker	
* message	
* commission_home	
* commission_foreign	
* home_change	
* foreign_change	
* free_home_change	
* free_foreign_change	
* lock_home_change	
* lock_foreign_change	
* open_position	
* close_position	
* position	
* profit	
* fee	
* total_profit	
* sum_profit

## note

for real run mode, you can retreive log as below
```python
from rbot import Logger

log = Logger()
log.restore("skelton_bot.log")
```

---
# Changes from release-0.2
* Exchange and market is separated. So you must make Exchange(such as `Bybit`) first, then `open_market` to build market object.
* `Market#download` is separated into three `Market#download_archive`, `Market#download_latest` and `Market#donwload_gap`
* `Runner#real_run` and `Runner#dry_run` now have `no_download` optional flag.
* Support `Bybit` exchange.


---

## links

[rbot github](https://github.com/yasstake/rbot)

[Example github](https://github.com/yasstake/rusty-bot)
[API manuals](https://github.com/yasstake/rusty-bot/blob/main/manual/manual.ipynb)

---
copyright(c) 2024 yasstake. 
All rights reserved.
Distributed under LGPL license.
NOTE: For some echange, it may have a such kind of an affliate link.
