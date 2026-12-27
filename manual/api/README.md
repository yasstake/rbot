# API マニュアル

[マニュアルの目次](../README.md)

| ページ | 内容 |
|---|---|
| [Agent](agent.md) | 自分で書くクラス。呼ばれるメソッドと引数 |
| [Session](session.md) | Agent が使う窓口。市場の情報、注文、損益 |
| [Runner](runner.md) | バックテスト、模擬実行、実取引を始める |
| [取引所と Market](market.md) | 取引所を作り、市場を開き、約定データを取得して読む |
| [Logger](logger.md) | 注文の記録を読む |
| [runs と Study](study-runs.md) | 過去の実行の一覧と比較、期間を分けた改良 |

## 共通の決まり

**時刻**: UTC のマイクロ秒（整数）です。DataFrame の中では日時型で、これも UTC です。

```python
from datetime import datetime, timezone

def us(year, month, day):
    return int(datetime(year, month, day, tzinfo=timezone.utc).timestamp()) * 1_000_000
```

**価格と数量**: 注文に渡すときは `Decimal` を使います。`float` や文字列も受け取りますが、`float` では誤差で刻みに合わなくなることがあります。

**売買の方向**: `"Buy"` か `"Sell"` です。

**通貨**: `home` は決済側の通貨（BTC/JPY なら円）、`foreign` は売買する側の通貨（BTC）です。

**状態の比べ方**: 注文の状態などは、文字列に直して比べます。

```python
if str(order.status) == "Filled":
    ...
```

## 補助の関数

| 関数 | 意味 |
|---|---|
| `NOW()` | 今の時刻（マイクロ秒） |
| `DAYS(n)`、`HHMM(h, m)`、`MIN(n)`、`SEC(n)` | 長さをマイクロ秒に直す |
| `DAYS_BEFORE(n)` | 今から n 日前の時刻 |
| `FLOOR_SEC(t, sec)` | `t` を `sec` 秒の区切りに切り捨てる |
| `time_string(t)` | 読める文字列に直す（UTC） |
| `get_data_root()`、`set_data_root(path)` | 約定データの保存場所を調べる、変える |
| `init_log()`、`init_debug_log()` | 内部のログを表示する。環境変数 `RUST_LOG` で詳しさを変えられる |

どれも `from rbot import NOW` のように読み込みます。

一覧にない名前（`_` で始まるもの、`dummy_` や `real_` で始まるものなど）は内部用です。予告なく変わるので使わないでください。
