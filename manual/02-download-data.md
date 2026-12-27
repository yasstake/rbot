# 2. 約定データを取得する

前へ: [インストールする](01-install.md) ｜ [目次](README.md) ｜ 次へ: [最初の Agent を書く](03-first-agent.md)

rbot のバックテストは、過去の約定（いつ、いくらで、どれだけ売買されたか）を1件ずつ再生します。その約定データを、取引所の公開ファイルから手元に保存します。API キーは要りません。

ここでは Bitbank の BTC/JPY を使います。1日2万件ほどと少なめで、短い時間で試せます。

## 手順

### 2-1. 3日分を取得する

ターミナルで実行します。日付は UTC で、`end` の日も含みます。

```sh
rbot-ai sync '{"exchange":"bitbank","symbol":"BTC/JPY","start":"2026-12-01","end":"2026-12-03"}'
```

取得済みの日はもう一度ダウンロードしません。

引用符の扱いが違うために上のコマンドがうまく動かないとき（Windows の PowerShell など）は、Python から取得できます。こちらは日付ではなく「直近何日分か」で指定します。

```python
from rbot import Bitbank

market = Bitbank(production=True).open_market("BTC/JPY")
market.download(7, verbose=True)     # 直近7日分
```

この方法を使ったら、このあとのコードの日付を、取得した期間に合わせて書き換えてください。

### 2-2. 中身を見る

`show_data.py` に保存して実行します。

```python
from datetime import datetime, timezone

from rbot import Bitbank


def us(year, month, day):
    """UTC の日付を、rbot が使うマイクロ秒に直す。"""
    return int(datetime(year, month, day, tzinfo=timezone.utc).timestamp()) * 1_000_000


market = Bitbank(production=True).open_market("BTC/JPY")

print(market.select_trades(us(2026, 12, 1), us(2026, 12, 2)))       # 約定そのもの
print(market.ohlcv(us(2026, 12, 1), us(2026, 12, 2), 60 * 60))      # 1時間足
```

2つの表が出れば成功です。どちらも [Polars](https://docs.pola.rs/) の DataFrame です。

## 覚えておくこと

- **時刻は UTC のマイクロ秒**（1970年からの秒数 × 1,000,000）で渡します。上の `us` 関数はこのあとも使います。日本時間の0時は、UTC では前日の15時です。
- **取得できるのは終わった日だけ**です。UTC の1日が終わるのは日本時間の翌朝9時で、公開はさらに後になります。[公開時刻の目安](ai-mcp.md#今日までを指定したとき)
- `production=True` は「本番の市場データを使う」という意味です。省略すると `False`（テスト環境）になります。これだけで注文が出ることはありません。

- **間を空けずに取得します。** 使われるのは、最新の日から途切れずに続いている範囲だけです。すでに別の期間のデータがあるなら、間の日も取得してください。

ほかの取引所、保存場所の変更、壊れたデータの直し方は[データの取得と保存](data.md)にあります。

---

次へ: [最初の Agent を書く](03-first-agent.md)
