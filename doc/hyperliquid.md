# Hyperliquid

市場データ、手元のデータからの履歴づくり（段階 1・2）、testnet での発注（段階 3）に対応している。mainnet の発注、残高、ユーザーストリームは未確認として宣言しており、通信前に止まる。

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
| `limit_order`, `market_order`, `cancel_order`, `open_orders`, `client_order_id`, `account`, `user_stream` | testnet の perps で対応（spot は非対応）、mainnet は未確認 | 下の「発注（testnet）」を参照 |
| `positions`, `funding`, `leverage`, `schedule_cancel` | 未確認 | 段階 4 以降 |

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

## 発注（testnet）

```python
exchange = Hyperliquid(False)                 # testnet
exchange.enable_order_with_my_own_risk = True
config = exchange.open_market("ETH/USDC:USDC").config
exchange.limit_order(config, "Buy", 1500, 0.01)
exchange.market_order(config, "Sell", 0.01)  # IOC、最良気配から 5% までの価格
exchange.open_user_stream()                   # orderUpdates と userFills
```

- 鍵は `HYPERLIQUID_API_KEY_TEST` に口座アドレス、`HYPERLIQUID_API_SECRET_TEST` に API ウォレットの秘密鍵（mainnet は `_TEST` なし）。API ウォレットは出金できない。照会は口座アドレス、署名は API ウォレットで行う。
- testnet の発注は perps だけ。spot の銘柄名 `@番号` は mainnet と testnet で番号が違う（HYPE/USDC は mainnet で @107、testnet で @1035）ため、spot の発注はトークン名で解決する段階 5 まで非対応にしている。
- 銘柄 ID は初回の発注時に `meta` / `spotMeta` から取得する（perps は一覧の順番、spot は 10000 + 番号）。
- 成行は Hyperliquid に存在しないので、最良気配から 5% 不利な価格の IOC 指値で出す。約定しなかった残りは取り消される（状態は Canceled）。
- 顧客注文 ID は 128 bit の cloid に変換して送る（`rbot_wallet::hyperliquid::cloid_for`）。応答とユーザーストリームでは元の ID に戻す。対応表はプロセス内だけなので、再起動前に出した注文の ID は空で返し、Session が保存済みの ID を取引所注文 ID から補う。
- ユーザーストリームは `orderUpdates`（状態と数量）と `userFills`（約定価格と手数料）を注文ごとにまとめて、1 つの注文として流す。接続直後に届く過去の約定（`isSnapshot`）は再通知しないが集計には入れ、まだ届いていない注文更新を待つ。集計は `Hyperliquid` オブジェクトごとに持ち、再接続をまたいで残る。同じ口座のオブジェクトを複数作っても、それぞれが全部の更新を受け取る。
- 注文照会と未約定一覧は、約定数量があれば `userFillsByTime` から価格と手数料を補う。`userFillsByTime` は 1 回 2,000 件までなので、最後の約定の時刻から続きを読む（境界の重複は除く）。2 つの要求の間に約定が増えて数量が合わないときは数回読み直し、それでも合わなければエラーにする。
- 残高は perps の証拠金（`clearinghouseState` の口座評価額を USDC の総額、引き出し可能額を free）と spot の残高を合わせたもの。建玉や資金調達料は段階 4 で扱う。
- testnet の手動確認: `cargo test -p hyperliquid live_testnet_limit_order_round_trip -- --ignored`（鍵と testnet の USDC が必要）。

## 銘柄

- 銘柄名は CCXT 形式。perps は `BTC/USDC:USDC`、spot は `HYPE/USDC`。
- 取引所側の名前（`trade_symbol`）は perps が `BTC`、spot が `@107` や `PURR/USDC`。
- 価格は有効数字 5 桁まで、かつ小数点以下は perps で 6 − szDecimals、spot で 8 − szDecimals 桁まで。銘柄一覧の `price_unit` が小数桁の上限、`price_sig_figs` が 5。
- HIP-3（builder が作った perps）はまだ銘柄一覧にない。
