# 困ったときは

[目次](README.md)

## インストール

| 症状 | 対処 |
|---|---|
| `rbot-ai` が見つからない | 仮想環境を有効にする。`uv tool` で入れた場合は `uv tool update-shell` を実行し、ターミナルを開き直す |
| `ModuleNotFoundError: No module named 'rbot'` | `python -m pip install rbot` を、プログラムを動かすのと同じ仮想環境で実行する。`uv tool` で入れた rbot は、普段の Python からは使えない |
| インストール中に Rust のエラーが出る | ビルド済みのない環境（Intel Mac など）です。Rust を入れてからやり直す |
| `Study` や `runs` がない | 0.5.1 より後の機能です。[対象の版](README.md#対象の版) |
| `rbot-ai serve` が始まらない | MCP には Python 3.10 以上が必要 |

## データ

| 表示や症状 | 原因と対処 |
|---|---|
| `no trades of this market are stored` | まだ取得していないか、`RBOT_DB_ROOT` が取得したときと違う。表示されたコマンドで取得する |
| `no trades are stored for this period` | その期間のデータがない。**取得したはずなのに出るときは、下の「保存したはずの日が読まれない」を見る** |
| `back_test skips days that are not stored` | 一部の日がない。結果は残りの日だけのもの。表示されたコマンドで取得する |
| `NO_FINISHED_UTC_DAYS` | 指定した日がまだ終わっていない。UTC の1日が終わるのは日本時間の翌朝9時 |
| `STALE_DATASET`（AI 連携） | データが変わった。`get_data_coverage` を呼び直し、新しい `dataset_id` を使う |
| `INCOMPLETE_DATA`（AI 連携） | 期間に、足りない日か検査していない日がある。`get_data_coverage` が返す `suggested_commands` を自分でターミナルから実行し、もう一度 `get_data_coverage` を呼んで新しい `dataset_id` を使う。`needs_review` の日はこのコマンドでは直らないので、その日を外すか、ファイルを調べる |
| `not found market (...)` | 銘柄名が違う。`BTCUSDT` ではなく `BTC/USDT` のように書く。[調べ方](markets.md#銘柄を調べる) |

### 保存したはずの日が読まれない

rbot が使うのは、**最新の日から途切れずに続いている範囲だけ**です。12月1〜3日を取得した後に12月20日を取得すると、間が欠けているので、1〜3日は使われなくなります。ファイルは消えていません。

間の日を取得すると、また使えるようになります。

```sh
rbot-ai sync '{"exchange":"bitbank","symbol":"BTC/JPY","start":"2026-12-01","end":"2026-12-20"}'
```

使える日は次のように確かめられます。

```python
from rbot import Bitbank, time_string

market = Bitbank(production=True).open_market("BTC/JPY")
days = market.archive_dates(0, 0)
print(len(days), time_string(min(days)), time_string(max(days)))
```

## Agent

| 症状 | 原因と対処 |
|---|---|
| `on_clock` が呼ばれない | `on_init` で `session.clock_interval_sec` を設定する |
| ほとんど売買しない | `session.ohlcv` が指定した本数より少ない。約定のない時間の足はないので、「本数がそろうまで待つ」条件を見直す |
| 同じ注文を何度も出す | 約定が `session.position` に反映される前に、次の判断をしている。`on_update` で確かめるか、注文中の印を付ける |
| `must be a multiple of price_unit` / `size_unit` | 刻みに合っていない。`market.config.round_price` と `round_size` を使う |
| `no reference price` | まだ市場の約定がない。少し待ってから注文する |
| `Agent has no method to call` | メソッド名の間違い。[一覧](api/agent.md) |
| `takes 0 positional arguments` | `Runner` の引数は名前付きで渡す。例: `exchange=exchange` |
| `session.board` が空、または価格が合わない | バックテストは過去の板を再生しない。`session.last_price` を使う。[理由](api/session.md#市場の情報) |

## 結果

| 症状 | 原因と対処 |
|---|---|
| 指定より1日長く再生される | `back_test` は触れた日を丸ごと再生する。`end_time` が UTC の0時ちょうどなら、その日も含む。前の日までにするには、0時の値から1を引く。日中の時刻から1を引いても変わらない |
| `session.log.orders` が空 | `dry_run` と `real_run` では `log_memory=True` を渡す |
| 自分で計算した損益と合わない | `total_profit` は手数料を引いた後。残った建玉は含まない。[違い](05-read-results.md#5-3-損益の種類を区別する) |
| Bybit で価格の桁や手数料が違う | 現物 `BTC/USDT` と無期限 `BTC/USDT:USDT` は別の市場 |
| Study を作った後、バックテストが `ValueError` になる | 期間が封印に触れている。[封印の動作](run-records.md#study-探索と検証を分ける) |

## 模擬実行と実取引

| 症状 | 原因と対処 |
|---|---|
| `stream ended and will not reconnect` | 配信が終わり、再接続できない。ネットワークを確かめて、始め直す |
| `... missed trades from ... to ...` という警告 | 配信が切れていた間の約定を取り直せなかった。その間の足は欠けている。[詳しく](data.md#配信が切れていた間の約定) |
| `start_proxy relays ...` | 配信元と `production` が違う。`unknown environment` なら rbot の版が違う。[両方をそろえる](streaming-mode.md#2-ボットを動かす) |
| `start_proxy is gone` | 配信元が止まり、`proxy_timeout` 秒たっても戻らない。配信元を起動してから始め直す。[詳しく](streaming-mode.md#配信元が止まったとき) |
| `start_proxy runs, but has had no stream of ...` | 配信元は動いているが、その市場の受信が終わったか、起動し直した配信元が市場を開いていない。配信元の画面を確かめ、市場を開いて起動し直す |
| `start_proxy does not relay ...` という警告 | 配信元がその市場を開いていない。配信元で `open_market_stream()` を呼んでから `start_proxy()` を呼ぶ |
| `... is from another start_proxy than the trades` | 配信元が起動し直された。新しい配信元の約定に進めば読める。[詳しく](streaming-mode.md#知っておくべき弱点) |
| 遅れの中央値が負という警告 | PC の時計が遅れている。時刻を合わせる |
| `Order feature is disabled` | 注文の許可がない。`exchange.enable_order_with_my_own_risk = True` は[実取引の説明](07-real-run.md)を読んでから |
| `RBOT_PUBLIC_ONLY was set for this process` | 実注文を禁止する設定で動いている。[意味と使いどころ](configuration.md#実注文を禁止する) |
| `cannot open log_file` | フォルダーがない、または書き込めない |
| 新しい注文が止まったまま | 結果の分からない注文が残っている。[保留を確認する](real-orders.md#保留を確認する) |
| Ctrl-C で止めると、後の処理が動かない | 1市場の実行では、プログラムごと終わる。結果を残すには `log_file` を使うか、`execute_time` で終わらせる。`dry_run_multi` は Ctrl-C でも結果を返す |

## 解決しないとき

`python -c "import rbot; print(rbot.__version__)"` の結果、OS、最小のコード、エラーの全文を添えて [GitHub の Issues](https://github.com/yasstake/rbot/issues) に報告してください。**API キー、口座の情報、`.env` の内容は貼らないでください。**
