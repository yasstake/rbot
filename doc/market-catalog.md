# 銘柄情報の更新

Rust は `modules/rbot_lib/src/common/exchange.json` を `include_str!` でビルド時に埋め込みます。
銘柄情報の読み込み、一覧取得、バージョン確認はオフラインで完結します。
GitHub への公開、ダウンロード、起動時の更新は行いません。
稼働中のプロセスには更新が反映されません。

## Python で確認する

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

## 新規注文の事前検査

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
| BackTest | 再生価格に設定されたスリッページを反映した模擬約定価格 |

`min_cost=None` は、埋め込みデータに金額の下限がないことを表します。取引所の制限がないとは断定できません。例えば Bitbank の BTC/JPY は最小数量を検査し、金額の下限は推測しません。Dry でも Bybit の BTC/USDT のように下限が設定された銘柄は金額を検査します。
成行の検査は概算です。価格変動、板の厚み、取引所独自の参照価格によって、検査に通った注文も取引所で拒否される場合があります。

`MarketCatalog.version()` と `session.catalog_version` は埋め込み JSON 全体の SHA-256 を返します。
バックテスト時はこの値と wheel を保存してください。再実行時に
`runner.back_test(exchange=exchange, market=market, agent=agent, catalog_version=saved_version)`
と指定すると、版が異なる場合は開始前にエラーになります。過去の版を自動取得する処理はありません。

## 開発時の再生成

リポジトリのルートで、開発用 Python 環境に `scripts/catalog/requirements.txt` の CCXT を用意します。
保存済み応答を使う場合は、同じディレクトリに `api-binance.json`、`api-bitbank.json`、
`api-bybit_spot.json`、`api-bybit_linear.json` を置きます。
それぞれ exchangeInfo、spot/pairs、instruments-info の完全な公開応答を使います。
取得日時をタイムゾーン付きで指定します。

```sh
python scripts/catalog/generate.py --responses target --as-of 2026-12-18T22:57:37+00:00
python -m unittest discover -s scripts/catalog
cargo test --frozen -p rbot_lib --lib common::ccxt_config
git diff --stat
```

取引所への通信を許可する開発環境でのみ、次のコマンドをローカルの定期ジョブから実行できます。
24時間以上経過した取引所だけを CCXT で取得します。定期ジョブの登録は行っていません。

```sh
python scripts/catalog/generate.py --live --if-older-than-hours 24
```

`--exchange bitbank` などで対象を限定できます。重複や価格・数量刻みの不正、商品区分ごとの有効銘柄の全消失または20%を超える減少を検出すると、書き換え前に停止します。
差分を確認後、`maturin build --frozen` で再ビルドし、新しい wheel をインストールしてプロセスを再起動してください。
