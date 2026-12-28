# 約定モデルの内部

バックテストと模擬実行が、注文をいくらで、いつ約定させるか。計算式を変えたら、この文書と `Runner` の docstring も直す。

過去の板は保存していないので、すべて約定ログ（取引所で成立した売買の記録）から計算する。

## 気配の推定

`Session::on_tick`（`modules/rbot_session/src/session.rs`）が、約定が1件届くたびに両側の気配を更新する。

| 届いた約定 | 更新 |
|---|---|
| 買い（買い手が成行） | 売り気配 `ask_edge` = その価格。買い気配がそれ以上なら `bid_edge` = 価格 − 1刻み |
| 売り（売り手が成行） | 買い気配 `bid_edge` = その価格。売り気配がそれ以下なら `ask_edge` = 価格 + 1刻み |

売買の間隔（スプレッド）は、最後の買い約定と最後の売り約定の差として、約定ログから決まる。1刻みは `price_unit`。

## 成行（taker）

| 実行方法 | 約定価格 | 時点と数量 |
|---|---|---|
| `back_test`。`order_latency_ms=0, cap_to_trade_volume=False` の `back_test_multi` と `dry_run_multi` | 買い: `ask_edge` + slip、売り: `bid_edge` − slip | 価格は注文した時点で決まる。全量。結果はコールバックの直後に反映 |
| それ以外の `back_test_multi` と `dry_run_multi` | 買い: 買い約定の価格 + slip、売り: 売り約定の価格 − slip | 注文が届いた後の、同じ方向の約定。`cap_to_trade_volume` ならその数量まで、残りは次の約定 |
| `dry_run`（1市場） | 今の板の注文を順に取った価格 | slip は使わない |

slip は `market_order_price_slip`。率ではなく価格の差で、注文量や値動きの激しさでは変わらない。

- 標準の値は `price_unit` の2倍（`modules/rbot_lib/src/common/ccxt_config.rs`）。約定ログから推定した値ではない。
- `back_test(market_order_price_slip=5)`、`back_test_multi(market_order_price_slip={"BTC/JPY": 5})`、`dry_run_multi`、`Study` の引数で変えられる。負の値と、`markets` にない名前はエラー。
- 売りの約定価格が0以下になるときは、約定させずに `OrderValidationError`（`ValueError` の一種）で実行を止める。注文時のほか、注文が届くまでに価格が下がった場合も確かめる。
- 使った値は実行記録の `markets[].market_order_price_slip` に残る。違う値は別の設定と数え、`compare_runs` は `costs` が違うと答える。

該当するコードは `calc_dummy_execute_price_by_slip`（`session.rs`）と `execute_simulated_tick`（`session/simulation.rs`）。

## 指値（maker）

`OrderList::consume_trade`（`modules/rbot_session/src/orderlist.rs`）。slip は使わない。

| 注文 | 約定する条件 | 価格 |
|---|---|---|
| 買い指値 | **売り**の約定が、指値より**安い**価格で出たとき | 指値 |
| 売り指値 | **買い**の約定が、指値より**高い**価格で出たとき | 指値 |

- 指値と同じ価格の約定では約定しない。待ち行列の順番が分からないため。
- 約定量は、その約定の数量まで。有利な価格の注文から順に割り当て、残りは次の約定を待つ。
- 手数料は `maker_fee`、成行は `taker_fee`。
- 遅延のない実行では、指値と取消もコールバックの直後に反映する。指値は次の約定から対象になる。
- 市場の気配を越える指値（すぐ約定する価格の指値）も、同じ条件で約定を待ち、maker として扱う。

## 注文を反映する時点

遅延のない実行（`back_test`、`dry_run`、`order_latency_ms=0, cap_to_trade_volume=False` の複数市場）では、注文と取消を `Session` の `dummy_q` に入れ、`Session::settle_orders` でまとめて反映する。時計や別スレッドは使わない。

| `settle_orders` を呼ぶ時点 | 対象 |
|---|---|
| 約定を処理する前（`on_clock` の前） | 前回の `on_update` で出た注文 |
| `on_clock` の後 | `on_clock` で出た注文 |
| 約定を指値に当てる直前 | 上の反映で呼ばれた `on_update` で出た注文 |
| `on_tick` と、その約定の `on_update` の後 | そこで出た注文 |
| 実行の終わり（エラーと Ctrl-C を含む） | 残り。`on_update` は呼ばない |

- ここで反映する結果（成行の約定、指値の受付、取消）の `update_time` は、注文や取消を出した時刻。指値が後の約定で成立したときは、その約定の時刻。日ごとの成績と `evaluate_from` の前後も、この時刻で分ける。
- 1回の呼び出しで処理するのは、その時点で出ている注文だけ。その `on_update` で出た注文は次の時点に回す。約定のたびに反対の注文を出す Agent が、同じ時刻に限りなく売買しないようにするため。
- 複数市場では、注文先の市場の約定を待たない。全市場の建玉と口座に反映してから `on_update` を呼び、その中で出た注文はどの市場でも次の時点に回す。どの注文がその時点で反映されるかは、`markets` に書いた順に左右されない。
- コールバックが例外を投げたら、残りの結果は通知せずに口座へ反映する。建玉と口座は食い違わない。
- 準備中の結果は、準備が終わったときに Agent へまとめて伝える。
- 0.5.1 までは、約定1件につき注文1回分だけを反映し、その約定では指値を約定させなかった。約定の少ない市場で指値を出し直すと、反映が追いつかなかった。結果を比べられないので、実行記録の `fill_model` に `orders_settle: "at_once"` を残す。`order_latency_ms` が1以上か `cap_to_trade_volume=True` の実行は変わっていないので、この印を付けない。

## 再現しないもの

板の厚み、指値の待ち行列、自分の注文による価格への影響。注文量が普段の約定量より大きい戦略では、slip を広げて結果の変わり方を確かめる。
