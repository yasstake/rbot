# Hyperliquid

市場データと、手元のデータからの履歴づくりに対応している（段階 1・2）。発注、残高、ユーザーストリームは未確認として宣言しており、通信前に止まる。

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
| `archive` | 非対応 | 公開の約定アーカイブがない。代わりに下の「履歴とバックテスト」の方法で作る |
| `recent_trades`, `trades_range` | 非対応 | 公開の REST がない |
| 発注・口座 | 未確認 | 段階 3 で `rbot_wallet` の署名を使って追加する |

`download()` は、アーカイブと直近約定を「非対応」と宣言した取引所ではその部分を飛ばし、1 分足で直近 2 日分を補完する。Runner の dry_run も同じ扱いで、`no_download=True` は不要。

## 履歴とバックテスト

バックテストは日ごとのアーカイブ（parquet）を読む。Hyperliquid には公開アーカイブがないので、次の 2 つの方法で作る。どちらも UTC の 1 日単位で、今日の分は作らない。

```python
# 1. 自分で記録した約定から作る（dry_run や download(connect_ws=True) で DB に貯まったもの）
reports = market.archive_recorded()          # start, end (µs) で範囲指定もできる

# 2. S3 のノードデータから作る（AWS アカウントと転送料が必要）
#    aws s3 cp s3://hl-mainnet-node-data/node_fills_by_block/20251219/ ./fills/20251219/ \
#        --recursive --request-payer requester
reports = market.import_node_fills("./fills")   # ファイルかディレクトリ。.lz4 はそのまま読める

Runner().back_test(exchange=exchange, market=market, agent=agent)
```

- 戻り値は日ごとの辞書で、`status`（archived / exists / partial / empty）、`records`（約定数）、`virtual`（1 分足から作った仮の約定の数）、`hours`（約定のあった時間帯の数）、`max_gap_sec`（約定の最大の空白）を持つ。
- 約定のない時間帯がある日は `partial` として書かない。配信が止まっていた日も混ぜるなら `allow_partial=True`。既にある日は `force=True` で上書きする。
- バックテストが読むのは、最新の日から途切れずに続いている範囲だけ。
- `import_node_fills` は `node_fills_by_block`（1 行 1 ブロック）と古い `node_fills`（1 行 1 約定）を読む。約定は売り手と買い手の両方に記録されているので、テイカー側（`crossed: true`）だけを残し、`tid` で重複を除く。
- 自前の記録には、配信の切断中の欠けや 1 分足からの補完分が混ざる。`virtual` と `max_gap_sec` で確かめてから使う。
- 公開アーカイブがある取引所（Binance など）では `archive_recorded` は使えない。

## 銘柄

- 銘柄名は CCXT 形式。perps は `BTC/USDC:USDC`、spot は `HYPE/USDC`。
- 取引所側の名前（`trade_symbol`）は perps が `BTC`、spot が `@107` や `PURR/USDC`。
- 価格は有効数字 5 桁まで、かつ小数点以下は perps で 6 − szDecimals、spot で 8 − szDecimals 桁まで。銘柄一覧の `price_unit` が小数桁の上限、`price_sig_figs` が 5。
- HIP-3（builder が作った perps）はまだ銘柄一覧にない。
