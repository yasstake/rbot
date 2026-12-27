# 取引所と銘柄

[目次](README.md)

## 対応状況

| 取引所 | 対象 | 過去の約定 | 直近の補完 | 実注文のコード |
|---|---|---|---|---|
| Binance | 現物 | 公開ファイル | 過去の約定 | あり |
| Bitbank | 現物 | 公開ファイル | 1分足 | あり |
| Bybit | リニア無期限 | 公開ファイル | 1分足 | あり |
| Bybit | 現物 | `rbot-ai sync` だけで取得できる | 1分足 | あり |
| Hyperliquid | 無期限、現物 | 公開ファイルなし。[作り方](hyperliquid.md#履歴とバックテスト) | 1分足 | なし |

- バックテストと模擬実行は、この表のすべてで使えます。Hyperliquid では先に履歴を作ります。
- **実注文は、どの取引所でも、実際の注文の成立、取消、口座通知を検証していません。** 確かめたのは、模擬の取引所を使った自動テストの範囲だけです。
- **Bitbank にテスト環境はありません。** `production=False` でも、REST の接続先は本番と同じです。

実行モードごとに自動テストで確かめた範囲は次のとおりです。

| モード | 通信せずに自動検証した範囲 |
|---|---|
| バックテスト | 固定した約定による部分約定、取消、決済、手数料、足の境界 |
| 模擬実行 | テスト用の板での成行約定、指値と取消、実注文の遮断、仮想残高の参照 |
| 実取引 | テスト用の取引所で、発注許可の切替、注文と取消の呼び出し、口座更新、未約定注文の同期失敗 |

## 銘柄の指定

銘柄は CCXT の統一シンボルで指定します。

| 種類 | 例 |
|---|---|
| 現物 | `BTC/JPY`、`BTC/USDT` |
| USDT 建ての無期限 | `BTC/USDT:USDT` |
| Hyperliquid の無期限 | `BTC/USDC:USDC` |

`BTC/USDT` と `BTC/USDT:USDT` は別の市場です。手数料も値動きも違います。

## 銘柄を調べる

銘柄の情報は rbot に埋め込まれていて、通信せずに調べられます。

```python
from rbot import MarketCatalog

print(MarketCatalog.status("bybit"))
print(MarketCatalog.symbols("bybit", "swap"))
print(MarketCatalog.symbols("bitbank", "spot", active_only=False))
market = MarketCatalog.market("bybit", "BTC/USDT:USDT")
print(market.active, market.min_size, market.min_cost, market.contract_size)
```

既定の一覧は取得時に有効だった銘柄だけを返します。対象は Binance・Bitbank の現物と Bybit の現物・リニア無期限契約です。
銘柄名は CCXT の symbol を使います。過去の別名でも検索できます。
停止・廃止銘柄は過去データ用に残し、新規注文の機能を無効にします。
有効状態は本番 API の取得時点のもので、現在やテスト環境での発注可否を保証しません。

## 注文の刻みと最小数量

指値注文では価格刻みと数量刻み、成行注文では数量刻みを検査します。どちらも数量が正で最小数量以上であることを確認します。刻みに合わない注文は自動で切り捨てず、理由を付けて拒否します。従来の切り捨てを希望する場合は `round_price` と `round_size` を明示的に呼んでください。

```python
from decimal import Decimal
from rbot import MarketCatalog

config = MarketCatalog.market("bybit", "BTC/USDT")
price = config.round_price(Decimal("50000.03"))
size = config.round_size(Decimal("0.0001001"))
config.validate_limit_order("Buy", price, size)
config.validate_market_order("Buy", size, reference_price=price)
```

どちらの検査も通信せず、成功時は `None`、条件違反時は `ValueError` を返します。ここで指定した参考価格は実際の発注には使いません。

`min_cost` が正の場合、価格 × 数量 × 契約サイズ（未設定時は1）が最小注文金額以上かを確認します。指値には注文価格を使います。成行の参考価格は次のとおりです。

| 経路 | 成行の参考価格 |
|---|---|
| Real・取引所への直接注文 | 同じ環境で同期済みの板。買いは最良売値、売りは最良買値。必要な板がなければ送信前に拒否 |
| Dry | 模擬約定に使う板の注文側の最良価格 |
| BackTest | 再生中の気配に[スリッページ](backtest-concepts.md#成行の価格とスリッページ)を反映した模擬約定価格 |

`min_cost=None` は、埋め込みデータに金額の下限がないことを表します。取引所の制限がないとは断定できません。例えば Bitbank の BTC/JPY は最小数量を検査し、金額の下限は推測しません。Dry でも Bybit の BTC/USDT のように下限が設定された銘柄は金額を検査します。
成行の検査は概算です。価格変動、板の厚み、取引所独自の参照価格によって、検査に通った注文も取引所で拒否される場合があります。

`MarketCatalog.version()` と `session.catalog_version` は埋め込み JSON 全体の SHA-256 を返します。
バックテスト時はこの値と wheel を保存してください。再実行時に
`runner.back_test(exchange=exchange, market=market, agent=agent, catalog_version=saved_version)`
と指定すると、版が異なる場合は開始前にエラーになります。過去の版を自動取得する処理はありません。

## 対応している操作を調べる

```python
from rbot import Bitbank, ExchangeConfig

exchange = Bitbank()
config = ExchangeConfig.open_exchange_market("bitbank", "BTC/JPY")
assert exchange.capabilities(config) == exchange.capabilities("BTC/JPY")
entry = exchange.capabilities(config)["client_order_id"]
assert entry["supported"] is False
print(entry["code"], entry["reason"])

class Agent:
    required_capabilities = ["trade_stream", "board_stream"]

    def on_tick(self, session, *args):
        pass
```

照会は組み込みの銘柄一覧とアダプターの実装を調べる。通信、認証、取引所側の取扱状況や口座権限の確認は行わない。
`supported` は対応、`unsupported` は理由が判明している非対応、`unverified` は未確認を表す。後者2つは実行できない。
未登録の文字列は銘柄解決時にエラーになる。取引所、商品種別、統一シンボル、ネイティブIDが一致しない設定は未確認として扱う。

| 操作名 | 用途 |
|---|---|
| `archive`, `recent_trades`, `trades_range`, `klines` | 履歴ファイル、直近約定、期間指定の実約定、ローソク足 |
| `board_snapshot`, `board_stream`, `trade_stream` | 板の取得、板配信、約定配信 |
| `limit_order`, `market_order`, `cancel_order`, `open_orders` | 指値、成行、取消、未約定注文 |
| `client_order_id`, `account`, `user_stream` | 顧客指定注文ID、残高、口座と注文の更新 |
| `swap_quote` | Swap見積もり。既存3社では非対応 |
| `positions`, `funding`, `leverage` | 先物の建玉、資金調達料、レバレッジ設定。既存3社では非対応 |
| `schedule_cancel` | 指定時刻に全注文を取り消す安全装置（Hyperliquid の `scheduleCancel`）。既存3社では非対応 |
