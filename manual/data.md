# データの取得と保存

[目次](README.md)

rbot は、過去の約定を1日1ファイルの Parquet に、直近の約定を SQLite に保存します。どちらも手元のディスクにあり、API キーは要りません。

## 取得する

| 方法 | 向いている場面 |
|---|---|
| `rbot-ai sync` | 期間を日付で指定する。バックテストの準備はこれが基本 |
| `market.download(日数)` | 直近の約定まで含めて、今日から何日分かを取る。`dry_run` と `real_run` は開始時に自動で行う |

### 期間を指定する

```sh
rbot-ai sync '{"exchange":"bybit","symbol":"BTC/USDT:USDT","start":"2026-12-01","end":"2026-12-07"}'
```

- 日付は UTC で、`end` の日を含みます。取得済みの日は取り直しません。ただし Binance 現物では、検査で壊れていると分かった日（`invalid`）だけ取り直して置き換えます。
- 使えるのは Binance 現物、Bitbank 現物、Bybit の現物とリニア無期限です。
- 今日を指定すると、終わった日までに切り詰めます。[詳しい動作と公開時刻の目安](ai-mcp.md#今日までを指定したとき)

### 直近の日数を指定する

```python
from rbot import Bybit

market = Bybit(production=True).open_market("BTC/USDT:USDT")
days = market.download(3, verbose=True)
for day in days:
    print(day["date"], day["status"])
```

戻り値は、取得を試した日ごとの結果です（0.5.1 では `None`）。`status` は `downloaded`、`missing`（取引所にファイルがない）、`failed`、`skipped`（失敗が続いたので試していない）のどれかです。取れなかった日があると `UserWarning` でも知らせます。

直近の約定を取引所が期間指定で配っていない場合は、1分足から仮の約定を作って埋めます。1分に4つの値しかないので、1分より短い足は粗くなります。

## 読む

```python
trades = market.select_trades(start, end)       # 約定そのもの
bars = market.ohlcv(start, end, 60)             # 60秒足
bars_by_side = market.ohlcvv(start, end, 60)    # 買いと売りを分けた足
prices = market.vap(start, end, 100)            # 価格100刻みの出来高
```

`start` と `end` は UTC のマイクロ秒です。結果は Polars の DataFrame です。引数と列は [Market](api/market.md) にあります。

## 保存場所と容量

```python
from rbot import get_data_root

print(get_data_root())
```

```sh
rbot-ai get_storage_info
```

`get_storage_info` は、市場ごとの容量とディスクの空きを返します。Binance の BTC/USDT のように約定の多い市場は、1日で数十 MB になることがあります。[採取した板](board-capture.md)は市場ごとの行に含まれず、全体の `capture` に入ります。

場所を変えるには、環境変数 `RBOT_DB_ROOT` を**すべてのターミナルとアプリで同じ値に**設定します。違う値にすると「データがない」と表示されます。プログラムの中では、市場を開く前に `rbot.set_data_root("/path/to/folder")` を呼んでも変えられます。どちらの場合も、指定したフォルダーの中に `RUSTYBOT_DATA` ができます。

**バックテストが読むのは、最新の日から途切れずに続いている範囲だけです。** 離れた期間を後から取得すると、古いほうは使われなくなります。間の日も取得してください。[詳しく](troubleshooting.md#保存したはずの日が読まれない)

## 配信が切れていた間の約定

`dry_run`、`real_run`、`start_proxy`、`open_market_stream()` で約定を受け取っている間に接続が切れると、rbot はつなぎ直した後に、その間の約定を取引所から取り直して保存します。操作は要りません。

| 取引所 | 埋め方 |
|---|---|
| Binance | すべて実際の約定で埋める |
| Bybit、Bitbank | 直近の約定で届く範囲は実際の約定で、それより前は1分足から作った仮の約定で埋める |
| Hyperliquid | 1分足から作った仮の約定で埋める |

- 仮の約定は、取引所の1分足から、保存済みの約定の分を引いて作ります。受け取った約定は消さず、出来高も二重に数えません。始値、高値、安値、終値と出来高は合いますが、1分より短い値動きと約定の件数は実際と違います。
- 1分足が確定するまで待つので、埋まるまで1分ほどかかることがあります。
- 実行中の `session.ohlcv` にも、埋めた後の足が出ます。**`on_tick` には届かず、模擬注文の約定にも使いません。** もう過ぎた約定だからです。
- 失敗すると間隔を空けて5回試し、それでも取れなければ `WARNING: ... missed trades from ... to ...` と表示します。次につなぎ直したときに、もう一度試します。
- 埋める前にプログラムを終えると、空いたまま残ります。日ごとのファイルを公開している取引所なら、公開後の `market.download()` で実際の約定に置き換わります。

何が起きたかは `market.stream_gaps()` で分かります。

```python
for gap in market.stream_gaps():
    print(gap["start_time"], gap["end_time"], gap["filled"])
```

| 項目 | 意味 |
|---|---|
| `start_time`、`end_time` | 最後に受け取った約定の時刻と、つなぎ直した時刻（UTC のマイクロ秒） |
| `filled` | `trades`: 実際の約定だけで埋めた。`candles`: 一部かすべてを1分足で埋めた。`missing`: まだ埋まっていない |
| `trades` | 追加した実際の約定の件数 |
| `candles_from`、`candles_to` | 1分足で埋めた範囲。なければ `0`。間に実際の約定が混ざることもある |

日ごとのファイルがある期間は、ファイルが優先されるので出ません。

## Binance 現物の履歴を検査して直す

`market.verify_data(start, end)` はローカルの日次 Parquet を検査します。ファイルの変更やネットワーク通信はありません。
`market.repair_data(start, end)` は同じ検査を行い、欠損・異常がある日だけ Binance の公開アーカイブから再取得します。実注文、API キー、銘柄 JSON の更新は不要です。

対象は Binance 現物の過去の日次アーカイブです。リアルタイム用 SQLite の書き換えや当日分の補完は行いません。Bybit と Bitbank では両メソッドを通信前に拒否します。

### 使用例

時刻は UTC の Unix マイクロ秒で指定します。開始を含み、終了を含みません。日中の時刻を指定した場合も、その期間に重なるファイルを日単位で検査・交換します。終了には本日 UTC 0 時以前を指定してください。

```python
from datetime import datetime, timezone
from rbot import Binance

market = Binance(production=True).open_market("BTC/USDT")
start = int(datetime(2025, 1, 1, tzinfo=timezone.utc).timestamp()) * 1_000_000
end = int(datetime(2025, 1, 8, tzinfo=timezone.utc).timestamp()) * 1_000_000

for day in market.verify_data(start, end):
    print(day["date"], day["status"], day["reason"])

# この呼び出しで、必要な日だけ公開アーカイブを取得する
for day in market.repair_data(start, end):
    if day["status"] == "failed":
        print(day["date"], day["error"])
```

`production` と保存先は、検査したい既存データを保存したときの設定に合わせます。
日付は UTC の YYYYMMDD です。再取得後も `reason` には当初の判定理由が残ります。

| status | 検査結果と動作 |
|---|---|
| ok | 検査に成功し、保存時のチェックサムと一致。再取得しません。 |
| missing | 日次ファイルがありません。再取得の対象です。 |
| invalid | 読み込み失敗、空、日付外・逆行する時刻、日内の約定 ID の重複・逆行・欠番、売買方向や価格・数量の異常、チェックサム不一致など。再取得の対象です。 |
| unverified | データ検査は通りましたが、現行の変換処理で保存した記録がありません。既定では保持します。 |
| repaired | その日の再取得・検査・置換に成功しました。`records` は保存した件数です。 |
| failed | ダウンロード、検査、保存などに失敗しました。`error` を確認してください。上場前、休場、公開遅延などでファイルが存在しないこともあります。 |

旧版が売買方向を逆に記録していても、Buy と Sell の値だけでは検出できません。先頭の1件だけが欠落した場合も同様です。旧版のデータを一度更新する場合は、対象期間を絞って次を実行してください。

```python
report = market.repair_data(start, end, include_unverified=True)
```

取得したファイルは同じ保存先の一時ディレクトリで変換し、検査後に置き換えます。元ファイルがある場合は同じディレクトリに `.bak` を残します。検証用の `.sha256` はローカルで変換後に作成します。配信元の完全性や日をまたぐ ID の連続性を保証するものではありません。空き容量を確認し、同じ保存先への同時書き込みは避けてください。

日付が飛んでいても古いファイルは削除しません。通常の再生に使える期間は最新日から連続した範囲です。間の欠損日を再取得すると、連続した期間が再計算されます。

### 形式と取得範囲

[Binance の公開ファイル仕様](https://github.com/binance/binance-public-data#data-information)に従い、現物 ZIP のミリ秒・マイクロ秒を内部のマイクロ秒にそろえます。先頭行が約定の場合も保持します。
[historicalTrades](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#old-trade-lookup) で直近の履歴を補う経路では、約定 ID をさかのぼり、指定期間に含まれる約定だけを保存します。日次ファイルの再取得にはこの経路を使いません。
