# 7. 実取引を始める前に

前へ: [模擬実行で確かめる](06-dry-run.md) ｜ [目次](README.md)

> **警告: `real_run` は実際の注文を出し、実際のお金が動きます。** 損失は利用者の負担です。必ず先に `back_test` と `dry_run` で確かめてください。
>
> **rbot の実取引は、実際の取引所での注文の成立、取消、口座通知をまだ検証していません。** 自動テストは、模擬の取引所を使ったものだけです。

## 始める前の確認

すべてに「はい」と言えるまで始めないでください。

- [ ] 設定を選ぶのに使わなかった期間でも、`back_test` で利益が出た
- [ ] `dry_run` を数週間動かし、バックテストと大きく違わなかった
- [ ] 注文量は、その取引所の最小に近い。全額を失っても困らない
- [ ] 1日の損失がいくらになったら止めるかを決め、Agent に書いた
- [ ] 止め方と、取引所の画面から注文を取り消して建玉を閉じる方法を知っている
- [ ] しばらくの間、画面の前で見ていられる

## 手順

### 7-1. API キーを用意する

取引所の画面で API キーを作り、[API キーと環境設定](configuration.md)のとおりに保存します。権限は注文と参照だけにし、**出金の権限は付けません**。

### 7-2. 口座の別名を決める

rbot は、注文の状態を口座ごとに保存します。再起動しても同じ注文を二重に出さないためです。口座ごとに決めた別名を、環境変数 `RBOT_ORDER_ACCOUNT` にいつも同じ値で設定します。

```sh
export RBOT_ORDER_ACCOUNT=main
```

### 7-3. 注文を許可して実行する

初期状態では、すべての注文が拒否されます。`enable_order_with_my_own_risk` を `True` にすると、実際の注文が出ます。

```python
from rbot import Bitbank, Runner

from first_bot import FirstBot

exchange = Bitbank(production=True)
exchange.enable_order_with_my_own_risk = True      # ここから先は実際のお金が動く
market = exchange.open_market("BTC/JPY")

session = Runner().real_run(
    exchange=exchange,
    market=market,
    agent=FirstBot(),            # 例の Agent は損をします。自分の Agent に置き換えてください
    execute_time=60 * 10,        # 最初は短い時間で
    verbose=True,
    log_file="real_run.log",
)
```

### 7-4. 取引所の画面で確かめる

終わったら、注文、約定、建玉、残高を取引所の画面で確かめます。**プログラムが止まっても、出した注文と建玉は取引所に残ります。** rbot は自動では閉じません。

## 気を付けること

- **Bitbank にテスト環境はありません。** `production=False` にしても、注文は本番と同じ場所に送られます。
- Binance と Bybit は、`production=False` でテストネットに接続します。テストネット用の API キーが必要です。
- 結果の分からない注文が残っている間、rbot は新しい注文を止めます。解除する前に、必ず取引所の画面で確認してください。[実注文の管理と復旧](real-orders.md)
- 切断中は、`real_run` が新規注文を止めて再接続を待ちます。再接続できない終わり方をすると、エラーで止まります。
- **`real_run` は、1つの取引所につき1プロセスだけで動かします。** 同じ口座で2つ目を始めるとエラーになります。[理由と入れ替えの手順](streaming-mode.md#実取引では-1つの取引所につき1プロセス)
- 複数市場の実注文には対応していません。
