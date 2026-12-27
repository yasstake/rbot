# 6. 模擬実行で確かめる

前へ: [結果を読む](05-read-results.md) ｜ [目次](README.md) ｜ 次へ: [実取引を始める前に](07-real-run.md)

`dry_run` は、今の市場の配信を受け取りながら、注文だけを模擬で行います。取引所に注文は送りません。API キーも要りません。Agent はそのまま使えます。

## 手順

### 6-1. 実行用のファイルを作る

`run_dry.py` に保存します。

```python
from rbot import Bitbank, Runner

from first_bot import FirstBot

exchange = Bitbank(production=True)
market = exchange.open_market("BTC/JPY")

session = Runner().dry_run(
    exchange=exchange,
    market=market,
    agent=FirstBot(),
    execute_time=60 * 30,        # 30分で終わる。0 なら止めるまで
    verbose=True,
    log_memory=True,             # 終わった後に session.log.orders を見るため
    log_file="dry_run.log",
)

print("手数料を引いた損益:", session.total_profit, "円")
print(session.log.orders)
```

### 6-2. 実行する

```sh
python run_dry.py
```

最初に直近数日の約定を取得し、その後に実行が始まります。取得を省くには `no_download=True` を渡します。始めたばかりの間は、足が足りずに売買しないことがあります。

### 6-3. 記録を読み直す

`log_file` に保存した記録は、後から読めます。

```python
from rbot import Logger

log = Logger()
log.restore("dry_run.log")
print(log.orders)
```

## バックテストとの違い

| 項目 | `back_test` | `dry_run` |
|---|---|---|
| データ | 保存した過去の約定 | 今の配信 |
| 成行の約定 | 直前の約定から決めた気配に、不利な値幅を足した価格 | 今の板にある注文を順に取った価格 |
| `session.board`（板） | 使えない | 使える |
| `log_memory` の既定値 | `True` | `False` |

指値の扱いはどちらも同じです。詳しくは[バックテストの考え方](backtest-concepts.md#rbot-の約定モデル)を見てください。

## 確かめること

- バックテストと同じくらいの頻度で売買しているか
- 期間が同じなら、損益の傾向が近いか。後日その日のデータを取得して `back_test` にかけると比べられます
- 数日動かしても、エラーや配信の途切れで止まらないか

30分の実行で分かるのは「動くこと」だけです。成績を見るには、数週間は動かしてください。

複数の市場を使うときは [`dry_run_multi`](multi-market-dry-run.md) を使います。複数のボットを同時に動かす考え方は[配信モード](streaming-mode.md)にあります。

---

次へ: [実取引を始める前に](07-real-run.md)
