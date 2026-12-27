# 4. バックテストを実行する

前へ: [最初の Agent を書く](03-first-agent.md) ｜ [目次](README.md) ｜ 次へ: [結果を読む](05-read-results.md)

保存した約定データの上で Agent を動かします。通信も注文もしません。

## 手順

### 4-1. 実行用のファイルを作る

`first_bot.py` と同じフォルダーに `run_backtest.py` を作ります。

```python
from datetime import datetime, timezone

from rbot import Bitbank, Runner

from first_bot import FirstBot


def us(year, month, day):
    """UTC の日付を、rbot が使うマイクロ秒に直す。"""
    return int(datetime(year, month, day, tzinfo=timezone.utc).timestamp()) * 1_000_000


exchange = Bitbank(production=True)             # 本番の市場データを使う。注文は出ない
market = exchange.open_market("BTC/JPY")

session = Runner().back_test(
    exchange=exchange,
    market=market,
    agent=FirstBot(),
    start_time=us(2026, 12, 1),
    end_time=us(2026, 12, 4) - 1,               # 12月3日の終わりまで
)

print("手数料を引く前の損益:", session.profit, "円")
print("手数料を引いた損益:  ", session.total_profit, "円")
print("残っている建玉:      ", session.position, "BTC")
```

### 4-2. 実行する

```sh
python run_backtest.py
```

3日分、約6万件の約定を再生します。次のように出ます。

```text
手数料を引く前の損益: 124.1780 円
手数料を引いた損益:   -5282.8160400 円
残っている建玉:       0.0 BTC
```

わずかな利益が、手数料を引くと5千円あまりの損失になりました。理由は[次のステップ](05-read-results.md)で調べます。

0.5.1 より後の版では、`rbot: run 3631d526, FirstBot: setting 1 of this strategy ...` という行も出ます。同じデータで何通りの設定を試したかの記録です。[実行記録と Study](run-records.md)

## 覚えておくこと

- **バックテストは UTC の1日単位で再生します。** `end_time` を `us(2026, 12, 4)` にすると、12月4日も丸ごと対象になります。3日までで止めるために1マイクロ秒を引いています。
- **保存されていない日は飛ばします。** 警告に、足りない日と取得コマンドが出ます。見落とすと、思ったより短い期間の結果を見ることになります。
- **引数はすべて名前付きで渡します。** 位置だけで渡すとエラーになります。

---

次へ: [結果を読む](05-read-results.md)
