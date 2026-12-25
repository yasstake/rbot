# rbot 改善計画（0.5.2 以降）

2026-12-25 調査。0.5.1 をマージした main（c1904eb）を対象とし、公開済みの 0.5.1 で再現を取った。行番号もこのコミットのもの。

## 結論

機能追加の前に、**エラーを出さずに間違った結果を返す箇所**を直す。0.5.1 で次の 3 件を再現した。

1. 同じ `Runner` で 2 回目の `back_test` をすると、`on_clock` が一度も呼ばれない
2. 日次ファイルが壊れていると、そこで再生が終わり、正常終了に見える
3. Bitbank の初回 `download()` は成功するが、今日の約定が約 23 時間分欠ける

「今日まで」の問題は 3 と A-1〜A-3 に当たる。

0.5.1 は main にマージ済み（PR 348）。以下の問題はどれも 0.5.1 に残っているので、修正は main の上で行い、0.5.2 とする。

## A. 「今日まで」のダウンロード

Bitbank の実 API で確認した仕様（2026-12-24 23:11 UTC）:

| 対象 | 今日（UTC） | 昨日（UTC） |
|---|---|---|
| 日別約定 `transactions/YYYYMMDD` | **404**（code 10000） | 200 |
| 1分足 `candlestick/1min/YYYYMMDD` | 200（現在まで） | 200 |

昨日分のファイルの更新時刻は、2 日とも 00:12 UTC（09:12 JST）だった。毎朝 9:00〜9:12 JST ごろは、昨日分もまだない可能性がある。

| # | 症状 | 原因 | 直し方 |
|---|---|---|---|
| A-1 | `rbot-ai sync` の終了日を今日にすると、過去の日も含め全体が `EXPECTED_1_TO_366_COMPLETED_UTC_DAYS` で失敗する | [history.py:34](../python/rbot/ai/history.py#L34) が期間ごと拒否する | 終わった UTC 日までに切り詰めて実行する。`effective_end` と、除いた日・理由・取得できる見込み時刻を返す |
| A-2 | 日本時間の 9 時前は「昨日まで」も同じエラーになる（08:15 JST に再現） | UTC ではまだ当日 | A-1 で解消する。メッセージに UTC と JST の両方を書く |
| A-3 | `back_test` の開始日を今日にすると、`PanicException: index out of bounds` | [market.rs:655](../modules/rbot_market/src/market.rs#L655) が空の日付一覧の先頭を読む | 保存済みの期間を書いた通常の例外にする |
| A-4 | 初回の `download()` 後、今日 0:00 から直近 60 約定までが空く。**エラーも警告も出ない** | Bitbank の足取得は[開始日の 1 日分だけ](../exchanges/bitbank/src/rest.rs#L106)で、[補完は昨日 0 時から](../exchanges/bitbank/src/market.rs#L121)始まる。昨日分だけ取って終わる | `RestPage::Time` で日ごとに今日まで進める |
| A-5 | 足で補完した範囲と実約定の境目で、実約定が最大 1 分ぶん消える（60 件中 5 件） | [market.rs:902](../modules/rbot_market/src/market.rs#L902) が、直前に保存した約定も含めて消す | 消す範囲を補完した範囲だけにする |

A-4 の実測: 1 回目は 55 件で、今日 0:00〜22:59 UTC が空。2 回目の `download()` で 5,567 件になり埋まった。`dry_run` / `real_run` も起動時に同じ処理を通るので、起動直後の `session.ohlcv()` が欠けた足を返しうる。

## B. 結果を誤らせる不具合

| # | 症状（実測） | 原因 | 直し方 |
|---|---|---|---|
| B-1 | 同じ `Runner` の 2 回目: `on_clock` が 143 回 → **0 回**。`on_tick` は両方 7,151 回 | [`run`](../modules/rbot_session/src/runner.rs#L751) が `current_clock` を戻さない。`back_test_multi` は戻している | `run` の先頭で `reset_count()` を呼ぶ |
| B-2 | 2 日目のファイルを半分に壊すと、20,515 件中 13,355 件で**正常終了** | スレッドが送る `ErrorMessage` を、単一市場の `run` は[ログに書くだけ](../modules/rbot_session/src/session.rs#L995) | `back_test_multi` と同じく例外にする |
| B-3 | Bitbank の MONA・BCC・LTC は配信に接続できない（30 秒で `stream subscription timed out`） | [ws.rs:147](../modules/rbot_lib/src/net/ws.rs#L147) が、約定ルームに 1 件届くまで接続完了としない。[上限は 30 秒](../modules/rbot_market/src/streams.rs#L131) | 板のルームだけで接続完了とし、約定は待たない |
| B-4 | 取引所がエラーを返しても、理由がどこにも出ない（401 で `response body = ` が空） | [rest.rs:351](../modules/rbot_lib/src/net/rest.rs#L351) が応答本文を読まず、代わりに**要求**の本文を表示する | 応答本文とコードをエラーに含める。要求の本文と署名は出さない |

B-3 の頻度を 12 月 23 日の約定から見積もると、30 秒間に約定がない確率は BTC・XRP 45%、ETH 56%、BCC 81%、LTC 87%、MONA 99%。BTC も静かな時間帯には失敗し、再接続も同じ処理を通る。

## C. ダウンロードと通信の堅牢化（コードから判断。再現は未実施）

- **一時的な障害を「ファイルなし」と扱う**: [`has_web_archive`](../modules/rbot_lib/src/net/rest.rs#L292) は、タイムアウトや 5xx も `false` にする。404 だけを「なし」とし、ほかは再試行する。
- **1 日の失敗で全体が止まる**: [`download`](../modules/rbot_lib/src/db/archive.rs#L136) は途中の 404 で残りを中止する。日ごとに結果を記録して続け、`verify_data` と同じ形の一覧を返す。
- **再試行とレート制限への対応がない**: 429・418 と `Retry-After` を扱う。再試行するのは読み取りだけで、**発注の POST は再送しない**。
- **ダウンロードに時間制限がない**: ファイル取得と存在確認に設定する。
- **接続を使い回していない**: 毎回 `Client::new()` しており、発注ごとに TLS 接続からやり直す。1 つを共有する。
- **保存が終わる前に戻る**: `download()` は DB スレッドに渡した時点で返る。直後の読み取りは古い内容になる（実測: 直後 5,815 件、3 秒後 55 件）。書き込み完了を待つ。
- **DB の書き込み失敗が呼び出し元に届かない**: [sqlite.rs:340](../modules/rbot_lib/src/db/sqlite.rs#L340) はログのみ。上の完了待ちで一緒に返す。

## D. 長時間運用とバックテスト（コードから判断）

- **注文記録が増え続ける**: 完了した注文も [`events`](../modules/rbot_session/src/session/lifecycle.rs#L531) に残り、注文が動くたびに[全件を書き直す](../modules/rbot_session/src/session/recovery.rs#L98)。再起動しても減らない。完了分は履歴に移し、重複通知を防ぐ期間だけ残す。
- **再接続中の約定が埋まらない**: 切断中の約定は DB に残らず、足が欠ける。再接続後に `RecentTrades` か足で補い、補った範囲を記録する。
- **注文を多く出すと指値が約定しにくい**: `back_test` は、[待ち行列に注文がある間の約定を指値に当てない](../modules/rbot_session/src/session.rs#L1358)。`back_test_multi` の `order_latency_ms` と `cap_to_trade_volume` を `back_test` でも選べるようにする。過去の結果が変わらないよう、既定値は今のまま。

## E. 整理

- 使われていないコードを消す: `ws.rs` の `managed` でない切替・同期処理、`rest.rs` の `latest_archive_date`、実装のない `MarketInterface`、`sqlite.rs` の欠損検出。
- 残ったデバッグ出力を消す: [Bybit の `kline start_time`](../exchanges/bybit/src/rest.rs#L205)、Bitbank の ping ごとの `warn`、公開データだけ使うときの「API KEY が未設定」。
- `import rbot` が [Ctrl-C の処理を置き換える](../python/rbot/__init__.py#L13)のをやめ、`KeyboardInterrupt` を通す。Jupyter ではカーネルごと終わりうる。
- `test/00_suite` は古い API を使い、CI でも動いていない。使うものを `test/offline` に移し、残りは消す。
- `bitflyer`（約 2,500 行）はパッケージに含まれない。残すか外すかを決める。

## 進め方

| PR | 内容 | 完了条件（オフラインテスト） |
|---|---|---|
| 1 | B-1、B-2、A-3 | 同じ `Runner` の 2 回の結果が一致する。壊れたファイルと範囲外の期間が例外になる |
| 2 | A-4、A-5、保存の完了待ち | 模擬 API で「昨日〜現在」に空きがなく、実約定が 1 件も減らない。戻った直後に読める |
| 3 | A-1、A-2 | 時計を 08:15・09:05・09:30 JST に固定し、切り詰めた期間と理由を確認する |
| 4 | B-3 | 約定が来ないルームでも接続が完了し、後から来た約定が届く |
| 5 | B-4、C の残り | 404・429・500・タイムアウトを区別する。POST の送信は常に 1 回 |
| **→ 0.5.2** | PR 1〜5 | |
| 6 | D | 1 万件の注文後も 1 回の書き込み量が増えない |
| 7 | E | 公開 API の変更なし |

PR 1 は小さく、影響が最も大きいので最初に行う。PR 1、3、4 は触るファイルが重ならず、並行できる。PR 2 と 5 はどちらもダウンロード処理を触るため、順に行う。

0.5.2 のリリースノートには、**同じ `Runner` を使い回した過去のバックテストはやり直しが必要**と書く。

その後の機能追加は [next-enhancements.md](next-enhancements.md) と [multi-venue-roadmap.md](multi-venue-roadmap.md) の順のままでよい。複数市場の Dry は 0.5.1 で実装済みなので、次は Python EA の入門 API か Hyperliquid の注文になる。

## 今回確認していないこと

- 実注文、口座、ユーザーストリーム（API キーが必要なため）
- Bybit・Binance・Hyperliquid のダウンロードと配信の実動作（コードのみ確認）
- バックテストの速度。日次ファイルを 1 行ずつ読んでいるので、改善前に計測する
