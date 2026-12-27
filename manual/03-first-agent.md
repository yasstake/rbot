# 3. 最初の Agent を書く

前へ: [約定データを取得する](02-download-data.md) ｜ [目次](README.md) ｜ 次へ: [バックテストを実行する](04-first-backtest.md)

rbot では、売買の判断をする部分を **Agent** と呼びます。決まった名前のメソッドを持つ、普通の Python クラスです。継承は要りません。

## 手順

### 3-1. ファイルを作る

次の内容を `first_bot.py` に保存します。

```python
from decimal import Decimal

SIZE = Decimal("0.001")          # 1回に売買する量（BTC）


class FirstBot:
    """直近10本の1分足の平均より終値が高ければ買い、低ければ売る。"""

    def on_init(self, session):
        session.clock_interval_sec = 60      # on_clock を60秒ごとに呼ぶ

    def on_clock(self, session, clock):
        closes = session.ohlcv(60, 10)["close"]     # 60秒足を最大10本
        if len(closes) < 5:                         # まだ足が足りない
            return

        rising = closes[-1] > closes.mean()
        if rising and session.position <= 0:
            session.market_order("Buy", SIZE)
        elif not rising and session.position > 0:
            session.market_order("Sell", SIZE)
```

仕組みを覚えるための例で、利益の出る戦略ではありません。

### 3-2. 呼ばれる順番を知る

| メソッド | 呼ばれるとき |
|---|---|
| `on_init(session)` | 開始時に1回。設定はここで行う |
| `on_clock(session, clock)` | `clock_interval_sec` で決めた秒数ごと |
| `on_tick(session, side, price, size)` | 市場で約定が起きるたび |
| `on_update(session, order)` | 自分の注文の状態が変わったとき。約定もここで分かる |

必要なものだけ書きます。`clock_interval_sec` を設定しないと `on_clock` は呼ばれません。

### 3-3. session でできることを知る

`session` は、市場の情報を読み、注文を出すための窓口です。

| 書き方 | 意味 |
|---|---|
| `session.ohlcv(60, 10)` | 60秒足を最大10本。未来の約定は含まない |
| `session.last_price` | 買い気配と売り気配の組 |
| `session.position` | 今の建玉。買いが正、売りが負 |
| `session.market_order("Buy", SIZE)` | 成行注文 |
| `session.limit_order("Buy", price, SIZE)` | 指値注文 |
| `session.cancel_order(order_id)` | 取消 |

すべての項目は [Session](api/session.md) と [Agent](api/agent.md) にあります。

## 覚えておくこと

- **約定のない時間の足はありません。** `session.ohlcv(60, 10)` は10本より少ないことがあります。例で `len(closes) < 5` と少なめに待っているのはこのためです。「10本そろうまで待つ」と書くと、取引の少ない市場ではほとんど売買しません。
- **数量と価格は `Decimal` で渡します。** 銘柄ごとの最小数量と刻みに合わない注文は、理由付きのエラーになります。[刻みの調べ方](markets.md#注文の刻みと最小数量)
- **取引所を直接操作しないでください。** 注文は必ず `session` から出します。そうすれば、同じ Agent が過去のデータでも、模擬実行でも、実取引でも動きます。

---

次へ: [バックテストを実行する](04-first-backtest.md)
