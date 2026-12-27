# Logger

[API マニュアル](README.md)

注文などの記録です。実行の後に `session.log` で読むか、`log_file` に保存したものを読み直します。

```python
from rbot import Logger

log = Logger()
log.restore("dry_run.log")
print(log.orders)
```

| 項目 | 意味 |
|---|---|
| `orders` | 注文と約定の DataFrame（下の表） |
| `account` | 残高の変化の DataFrame。実取引で記録される |
| `log["名前"]` | `session.log_indicator` で記録した指標。列は `timestamp` と、その名前 |
| `run_info` | 実行の内容と結果の辞書（0.5.1 より後の版）。古いログでは `None` |
| `restore(path)` | ファイルから読む |
| `dump(path)` | メモリにある記録をファイルに書く。**同じ名前のファイルは上書きする** |

`dry_run` と `real_run` では、`log_memory=True` にしないと `session.log.orders` が空になります。

## log_file の名前

- `.log` がなければ付けます。
- 複数市場では市場ごとに分かれます。`run.log` は `run-<市場名>.log` になります。
- 同じ名前のファイルがすでにあると、最後に変更した時刻（UTC）を付けた名前で残します。例: `run.20261227-091530.log`。**0.5.1 では、残さずに消えます。**
- ファイルを開けないときは、実行を始めません。

## orders の列

| 列 | 意味 |
|---|---|
| `log_id` | 記録の番号 |
| `symbol`、`order_id`、`client_order_id`、`transaction_id` | 銘柄と各種の ID |
| `create_time`、`update_time` | 注文と更新の時刻（UTC） |
| `status`、`order_side`、`order_type`、`is_maker` | 状態、方向、種類、メーカー側か |
| `order_price`、`order_size`、`remain_size` | 注文した価格と数量、残り |
| `execute_price`、`execute_size`、`quote_vol` | 約定の価格、数量、金額 |
| `commission`、`commission_asset`、`commission_home`、`commission_foreign` | 手数料と通貨、決済側と売買側に分けた額 |
| `open_position`、`close_position`、`position` | 建てた数量、閉じた数量、その後の建玉 |
| `profit`、`fee`、`total_profit` | この行の損益、手数料、差し引き |
| `sum_profit` | `total_profit` の累計 |
| `home_change`、`foreign_change` | 残高の変化。`free_` は使える分、`lock_` は注文で押さえた分 |
| `message` | 補足 |
