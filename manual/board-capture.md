# 板を採取する

[目次](README.md)

板（注文の一覧）は、過去の分を後から取得できません。調べたいときは、その時間に採取します。1回の採取は最長1時間です。

採取には API キーも口座も要りません。注文は出ず、バックテストで使う約定の履歴も変わりません。採取できるのは Binance、Bybit、Bitbank、Hyperliquid です。

採取した板を MCP で分析する機能と、バックテストで使う機能は、まだありません。中身は [Python で読めます](#python-で読む)。

## 採取する

```sh
rbot-ai capture_board '{"exchange":"bybit","symbol":"BTC/USDT:USDT","seconds":600,"note":"指標発表の前後"}'
```

- `seconds` は秒数です。省略すると600、上限は3600です。
- `note` は後で見分けるためのメモです（省略可、500文字まで）。API キーなどの秘密情報は書かないでください。
- 途中でやめるには Ctrl-C を押します。それまでの分は残ります。
- 接続が切れると自動でつなぎ直し、その間を欠落（`gaps`）として記録します。
- ディスクの空きが 1GB 未満なら始めません。

終わると、保存先と容量が表示されます。2026年12月の測定では、75秒で Bybit の BTC/USDT 先物が 0.44MB でした。値動きの荒い時間は増えます。

取引所が公開する最も深い板を採ります。深さは取引所で違います。

| 取引所 | 片側の段数 |
|---|---|
| Bybit | 1万段以上 |
| Binance | 最大7500段 |
| Bitbank | 約200段 |
| Hyperliquid | 最大20段。最良気配の近くしか分かりません |

## 一覧を見る

```sh
rbot-ai list_board_captures
```

新しい順に表示します。`status` の意味は次のとおりです。

| `status` | 意味 |
|---|---|
| `complete` | 最後まで保存できた。Ctrl-C で止めた分も含む |
| `recording` | 採取中 |
| `interrupted` | 強制終了や停電で途切れた。最後の約10秒を除いて残っている |
| `unreadable` | 情報を読めない。始めた直後に途切れたか、ファイルが壊れている |

強制終了の直後は、1分ほど `recording` と表示されます。

## 残す、消す

採取は終了から**7日で期限切れ**になり、次に `capture_board` を始めたときに削除されます。何を消したかは画面に出ます。期限切れでも、フォルダーに自分のファイルを置いていれば削除しません。

消さずに残すには、一覧の `capture_id` を指定します。採取中でも指定できます。

```sh
rbot-ai keep_board_capture '{"capture_id":"bybit-linear-BTCUSDT-20261228T030000Z"}'
```

自分で消すときは、まず対象と容量を確かめます。このコマンドだけでは消えません。

```sh
rbot-ai delete_board_captures '{"capture_ids":["bybit-linear-BTCUSDT-20261228T030000Z"]}'
```

`"confirm": true` を付けると消えます。元には戻せません。

```sh
rbot-ai delete_board_captures '{"capture_ids":["bybit-linear-BTCUSDT-20261228T030000Z"],"confirm":true}'
```

採取全体の容量は、`rbot-ai get_storage_info` の `bytes` の `capture` で分かります。

## Python で読む

一覧の `path` のフォルダーに、次のファイルがあります。

| ファイル | 内容 |
|---|---|
| `meta.json` | 取引所、銘柄、期間、欠落、価格と数量の桁（`scale`） |
| `board.parquet` | 板の変化。1行が1つの価格 |
| `trades.parquet` | 同じ期間の約定 |
| `ranges.parquet` | 板が確かに分かる価格の範囲 |

価格と数量は整数です。`整数 / 10^桁` で元の値に戻ります。次のコードは、最後に分かっていた最良気配を表示します。

```python
import json
from datetime import datetime, timezone
from pathlib import Path
import polars as pl

folder = Path("一覧の path")
meta = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
scale = meta["scale"]
rows = pl.read_parquet(folder / "board.parquet")

# 最後の全量から後の変化を、価格ごとに最後の値だけ残す
start = rows.filter(pl.col("snapshot"))["seq"].max()
book = (rows.filter(pl.col("seq") >= start)
        .group_by("side", "price", maintain_order=True).last()
        .filter(pl.col("size") > 0)
        .with_columns(pl.col("price") / 10 ** scale["price"], pl.col("size") / 10 ** scale["size"]))
# 切断したまま終わった採取では、板が分かるのは切断の時点まで
lost = meta["gaps"] and meta["gaps"][-1]["end"] is None
until = meta["gaps"][-1]["start"] if lost else meta["ended"]
print(datetime.fromtimestamp(until / 1e6, timezone.utc), "切断の直前" if lost else "採取の終わり")
print("買い", book.filter(pl.col("side") == 0)["price"].max())
print("売り", book.filter(pl.col("side") == 1)["price"].min())
```

`interrupted` の採取は、`board-00000.parquet` のような約10秒ごとのファイルに分かれています。桁はファイルごとに違うことがあり、`meta.json` の `parts` に順に入っています。

`ranges.parquet` の範囲より外の価格は、注文があっても記録されていないことがあります。`bid_to` か `ask_to` が空なら、その側は全体が分かっています。列の詳しい説明は[設計書](../doc/board-capture-design.md#保存)にあります。
