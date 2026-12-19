# Binance 現物の約定履歴を検査・再取得する

`market.verify_data(start, end)` はローカルの日次 Parquet を検査します。ファイルの変更やネットワーク通信はありません。
`market.repair_data(start, end)` は同じ検査を行い、欠損・異常がある日だけ Binance の公開アーカイブから再取得します。実注文、API キー、銘柄 JSON の更新は不要です。

対象は Binance 現物の過去の日次アーカイブです。リアルタイム用 SQLite の書き換えや当日分の補完は行いません。Bybit と Bitbank では両メソッドを通信前に拒否します。

## 使用例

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

## 形式と取得範囲

[Binance の公開ファイル仕様](https://github.com/binance/binance-public-data#data-information)に従い、現物 ZIP のミリ秒・マイクロ秒を内部のマイクロ秒にそろえます。先頭行が約定の場合も保持します。
[historicalTrades](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#old-trade-lookup) で直近の履歴を補う経路では、約定 ID をさかのぼり、指定期間に含まれる約定だけを保存します。日次ファイルの再取得にはこの経路を使いません。
