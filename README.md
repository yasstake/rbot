# rbot

Rust と Python で動作する暗号資産の取引フレームワークです。個々の約定を再生するバックテスト、模擬実行（Dry）、実取引（Real）に対応しています。バックテストと模擬実行では、複数の市場や取引所を一つの Agent で同時に扱えます。

- 売買の判断を書いた Python のクラス（Agent）を、3つのモードで書き換えずに動かせます
- Binance、Bitbank、Bybit に対応。Hyperliquid は市場データだけに対応
- 結果は [Polars](https://docs.pola.rs/) の DataFrame で受け取れます
- AI アプリから約定データを調べる MCP サーバーが付いています

**実取引（`real_run`）は実際のお金が動きます。実際の取引所での注文の成立、取消、口座通知はまだ検証していません。**

![backtest sample](https://github.com/yasstake/rbot/blob/87fff10f16b364816f4c6281a07e0bc7d338e486/img/backtest_sample.png?raw=true)

## インストール

```sh
python -m venv .venv
. .venv/bin/activate        # Windows の PowerShell では .venv\Scripts\Activate.ps1
python -m pip install "rbot>=0.5.1"
```

ビルド済みの対応環境は macOS（Apple Silicon）、Linux x86_64、Windows x64 です。Python 3.9 以上が必要です。同じファイルを [GitHub Release](https://github.com/yasstake/rbot/releases) でも配布しています。

AI アプリから使うだけなら、[uv](https://docs.astral.sh/uv/getting-started/installation/) で `rbot-ai` コマンドを入れます。

```sh
uv tool install --python 3.12 "rbot>=0.5.1"
rbot-ai mcp_config          # AI アプリへの登録手順を表示
```

詳しくは[インストールする](manual/01-install.md)を見てください。0.3 系から更新する場合は、データの取り直しと Agent の修正が必要です。[変更点](manual/changes.md)を先に確認してください。

## 使ってみる

約定データを取得して、

```sh
rbot-ai sync '{"exchange":"bitbank","symbol":"BTC/JPY","start":"2026-12-01","end":"2026-12-03"}'
```

Windows の PowerShell などで引用符のエラーになるときは、[Python から取得](manual/02-download-data.md#2-1-3日分を取得する)してください。同じ市場の別の期間をすでに保存しているなら、[間の日も取得](manual/troubleshooting.md#保存したはずの日が読まれない)してください。途切れていると、古いほうは使われません。

Agent を書いて動かします。API キーは要らず、注文も出ません。

```python
from datetime import datetime, timezone
from decimal import Decimal

from rbot import Bitbank, Runner


class MyAgent:
    def on_init(self, session):
        session.clock_interval_sec = 60              # 60秒ごとに on_clock を呼ぶ

    def on_clock(self, session, clock):
        closes = session.ohlcv(60, 10)["close"]      # 1分足を最大10本
        if len(closes) < 5:
            return
        rising = closes[-1] > closes.mean()
        if rising and session.position <= 0:
            session.market_order("Buy", Decimal("0.001"))
        elif not rising and session.position > 0:
            session.market_order("Sell", Decimal("0.001"))


def us(year, month, day):
    return int(datetime(year, month, day, tzinfo=timezone.utc).timestamp()) * 1_000_000


exchange = Bitbank(production=True)
session = Runner().back_test(
    exchange=exchange, market=exchange.open_market("BTC/JPY"), agent=MyAgent(),
    start_time=us(2026, 12, 1), end_time=us(2026, 12, 4) - 1)
print("手数料を引いた損益:", session.total_profit, "円")
```

これは使い方の例で、利益の出る戦略ではありません。順を追った説明は[マニュアル](manual/README.md)にあります。

## 文書

| 対象 | 場所 |
|---|---|
| 使う人 | [マニュアル](manual/README.md)（はじめの7ステップ、項目別の説明、[API マニュアル](manual/api/README.md)） |
| rbot を開発する人 | [doc/](doc/)（設計、計画、[取引所の追加](doc/adapter-capabilities.md)、[ビルドと公開](doc/release.md)） |

以前の版の例: [sample1: basil bot](https://github.com/yasstake/rusty-bot/blob/main/tutorial/basilbot/basilbot_backtest.ipynb)、[sample2: breakout bot](https://github.com/yasstake/rusty-bot/blob/main/tutorial/channel_breakout/breakout_agent.ipynb)

## 構成

![architecture](https://github.com/yasstake/rbot/blob/87fff10f16b364816f4c6281a07e0bc7d338e486/img/rbot_outline.png?raw=true)

- `Agent`: 自分で書く売買の判断
- `Session`: Agent の窓口。市場の情報、注文、損益
- `Market`: 取引所の1つの市場。約定データの取得と保存
- `Runner`: Agent を各モードで動かす
- `Logger`: 注文の記録

---
copyright(c) 2022-2026 yasstake.
All rights reserved.
Distributed under LGPL license.
NOTE: For some exchanges, an affiliate link may be included.
