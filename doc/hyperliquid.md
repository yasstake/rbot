# Hyperliquid

市場データだけに対応している（段階 1）。発注、残高、ユーザーストリームは未確認として宣言しており、通信前に止まる。

```python
from rbot import Hyperliquid

exchange = Hyperliquid()            # production=False なら testnet
market = exchange.open_market("BTC/USDC:USDC")   # perps。spot は "HYPE/USDC" など
market.download(1, connect_ws=True) # 1 分足で直近を補完し、配信の記録を始める
market.open_market_stream()         # 板（20 段）と約定の配信
```

## 対応状況

| 操作 | 状態 | 備考 |
|---|---|---|
| `board_snapshot`, `board_stream` | 対応 | `l2Book`。毎回全量のスナップショット（20 段まで） |
| `trade_stream` | 対応 | `trades` |
| `klines` | 対応 | `candleSnapshot` の 1 分足。取得できるのは直近 5000 本（約 3.5 日）だけ |
| `archive` | 非対応 | 公開の約定アーカイブがない。S3 の `node_fills` は AWS 認証が必要で未対応 |
| `recent_trades`, `trades_range` | 非対応 | 公開の REST がない |
| 発注・口座 | 未確認 | 段階 3 で `rbot_wallet` の署名を使って追加する |

`download()` は、アーカイブと直近約定を「非対応」と宣言した取引所ではその部分を飛ばし、1 分足で直近 2 日分を補完する。履歴を貯めるには配信を動かし続けて記録する。Runner の dry_run はアーカイブと直近約定を必要とするので、Hyperliquid では `no_download=True` を指定する。

## 銘柄

- 銘柄名は CCXT 形式。perps は `BTC/USDC:USDC`、spot は `HYPE/USDC`。
- 取引所側の名前（`trade_symbol`）は perps が `BTC`、spot が `@107` や `PURR/USDC`。
- 価格は有効数字 5 桁まで、かつ小数点以下は perps で 6 − szDecimals、spot で 8 − szDecimals 桁まで。銘柄一覧の `price_unit` が小数桁の上限、`price_sig_figs` が 5。
- HIP-3（builder が作った perps）はまだ銘柄一覧にない。
