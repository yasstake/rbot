# AI / MCP 連携

[目次](README.md)

rbot には、Claude や ChatGPT、Codex などの AI アプリから約定データを調べるための MCP サーバーが付いている。自分の PC の中で動き、AI に渡るのは集計結果や、頼んだ範囲の約定だけ。**注文を出すツールはない。**

急ぐ人は次の順に進める。

1. [導入する](#導入)
2. [AI アプリに登録する](#mcp-接続)
3. AI に「rbot で何ができるか調べて」と頼む。足りないデータがあれば、AI が取得コマンドを示すので、自分でターミナルから実行する

保存した個々の約定を、取引所の約定 ID と UTC マイクロ秒で照会できる。たとえば AI に次のように依頼する。

> BTC/USDT の指定した1分間を1秒ごとに集計して、売り数量が最も多かった秒を特定して。その前後を100約定ごとのティック足で比べて、最大の約定と同時刻の取引を記録順に見せて。データ不足なら理由を教えて。

履歴系 API は下表の全市場で使える。exchange を省略すると従来どおり binance になる。市場は統一シンボルで区別する。

| exchange | symbol の例 | 約定データ・四本値・各種集計 | spot_breakout_v1 | two_venue_spread_v1 |
|---|---|---|---|---|
| binance | BTC/USDT | 現物 | 対応 | 対応 |
| bitbank | BTC/JPY | 現物 | 対応 | 対応 |
| bybit | BTC/USDT | 現物 | 対応 | 対応 |
| bybit | BTC/USDT:USDT | リニア無期限 | 対象外 | 対応 |

list_markets の ai_history_supported と ai_strategy_supported（spot_breakout_v1）、ai_strategies は AI 用の対応範囲を示す。backtest は、自作の戦略を1市場（single_market）と複数市場（multi_market）でバックテストできるかを示す。Bybit 現物の公開 CSV は CLI 専用のデコーダーで処理する。通常の Rust アダプターの archive 対応と区別する。公開ファイルの有無は銘柄・日付で異なる。板の厚み、指値の待ち行列、発注者の同一性は約定履歴から特定できない。板の厚みは、[採取した板](#採取した板を調べる)があれば調べられる。

## 導入

[uv](https://docs.astral.sh/uv/getting-started/installation/) で導入する例。仮想環境の作成と Rust は不要。MCP のライブラリも入る。pip での導入、対応環境、ソースからの導入は [インストールする](01-install.md) を参照。

```sh
uv tool install --python 3.12 "rbot>=0.5.1"
rbot-ai list_markets '{"exchange":"binance","symbol":"BTC/USDT"}'
rbot-ai index_history '{"symbol":"BTC/USDT","start":"2025-01-03","end":"2025-01-04"}'
```

既存の rbot 保存先を使う。変更するときは CLI と MCP の両方で同じ RBOT_DB_ROOT を指定する。index_history は通信せず、日次ファイルを検査して隣に索引を作る。対象は UTC の完了日（最大366日）。同じ保存先での同時更新は避ける。

日付（YYYY-MM-DD）で指定する期間は、どのコマンドとツールでも start の UTC 0時から end の翌日 UTC 0時まで。end の日も丸ごと含む。1日分なら start と end を同じ日にする。end に指定できるのは UTC の前日まで。sync と index_history だけは今日も指定でき、終わった日までに切り詰めて実行する（下記）。from_us と to_us のようなマイクロ秒の整数は時刻の指定で、to_us ちょうどは含まない。0.4.0a1 では end の日を含まなかったため、以前のコマンドや計画の end は1日前に直す。

不足分を取得する場合に限り、CLI で次を実行する。Binance の sync は既存の [repair_data](data.md#binance-現物の履歴を検査して直す) で欠損・異常日を取得する。旧形式の unverified は自動交換しない。終了時に、検証できた日数と保存先のフォルダーを標準エラー出力に表示し、標準出力の JSON には saved_to として入れる。max_bytes は銘柄別の取得開始前の停止目安で、最終日の取得やバックアップにより超過し得る。自動スケジュールは設定しない。

```sh
rbot-ai sync '{"symbol":"BTC/USDT","start":"2025-01-03","end":"2025-01-04","max_bytes":10000000000}'
```

Bybit と Bitbank の sync は、欠けている日の公開ファイルを取得し、行の時刻順・対象日・売買方向・正の価格と数量・日内の ID 重複を検査して保存する。既存の異常ファイルは自動上書きしない。日付付き ID がない Bybit 現物の既存ファイルは unverified とする。

```sh
rbot-ai sync '{"exchange":"bitbank","symbol":"BTC/JPY","start":"2025-06-01","end":"2025-06-01"}'
rbot-ai sync '{"exchange":"bybit","symbol":"BTC/USDT","start":"2025-06-01","end":"2025-06-01"}'
rbot-ai sync '{"exchange":"bybit","symbol":"BTC/USDT:USDT","start":"2025-06-01","end":"2025-06-01"}'
```

### 今日までを指定したとき

UTC の1日が終わるのは日本時間の翌朝9時なので、9時より前は日本の昨日もまだ終わっていない。sync は終わった日までを取得し、残りを次の項目と標準エラー出力で知らせる。

| 項目 | 内容 |
|---|---|
| requested_end | 指定した end |
| effective_end | 実際に対象とした最後の日。結果の end も同じ値で、他のツールにはこの日付を渡す |
| not_available | まだ取得できない日。date、reason、expected_at（取得できる見込みの時刻、UTC）、message（UTC と日本時間の両方） |

| reason | 意味 |
|---|---|
| UTC_DAY_NOT_FINISHED | UTC でまだ終わっていないので、対象から除いた |
| NOT_PUBLISHED_YET | 終わったが、公開ファイルがまだない。対象には残り、days では missing になる |

終わった日が1日もなければ NO_FINISHED_UTC_DAYS のエラーになる。明後日以降の日付は入力の誤りとして扱う。

見込み時刻は目安。2026年12月の20日分の公開時刻から決めた。

| 市場 | 日本時間 |
|---|---|
| bitbank | 9:15 |
| bybit リニア | 10:15 |
| bybit 現物 | 11:05 |
| binance | 12:10 |

## MCP 接続

rbot-ai mcp_config は、実行した rbot-ai の絶対パスを埋めた登録手順を表示する。設定ファイルは変更しない。RBOT_DB_ROOT を指定して実行すると、その保存先も設定に含める。仮想環境の場所を変えたときは再実行して登録し直す。

```sh
rbot-ai mcp_config                     # 全クライアント分を表示
rbot-ai mcp_config claude-code | sh    # Claude Code に登録（macOS・Linux）
```

クライアント名は claude-code、claude-desktop、chatgpt、codex。Claude Code に登録済みの場合は、先に `claude mcp remove --scope user rbot` を実行する。

手で書く場合の stdio 設定例。command は rbot-ai の実際の絶対パスに置き換える。API キーは不要。rbot-ai は RBOT_PUBLIC_ONLY を設定し、取引所の鍵を読み込まない。AI が書いた Python は rbot-ai の外で動くので、[実注文を禁止する設定](configuration.md#実注文を禁止する)は別に要る。履歴取得、任意コード、実注文のツールは公開しない。

```json
{
  "mcpServers": {
    "rbot": {
      "command": "/absolute/path/to/.venv/bin/rbot-ai",
      "args": ["serve"]
    }
  }
}
```

### できることを調べる

get_capabilities は、この環境の rbot で何ができるかを返す。通信はしない。機能ごとに、使えるか（available）、用途、入口、制限を示し、使えない機能には理由と有効にする方法を付ける。available は表ではなく実物から判定する。CLI でも使える。

```sh
rbot-ai get_capabilities
rbot-ai get_capabilities '{"topic":"multi_market_backtest"}'
```

| topic | 内容 |
|---|---|
| single_market_backtest | Runner.back_test の引数、コールバック、再現しないもの、動く例 |
| multi_market_backtest | Runner.back_test_multi の引数、コールバック、約定モデル、再現しないもの、動く例。同じ Agent をライブで試す Runner.dry_run_multi の引数と説明（live） |
| prepare_data | 足りない約定データを用意する手順 |
| improve_strategy | Study を使って戦略を改良する手順（0.5.1 より後の版） |

- 自作の戦略は MCP のツールではなく、利用者の Python で Runner を使って検証する。validate_strategy_plan と evaluate_strategy_plan は組み込み戦略専用。
- available は MCP サーバーの環境についての判定。`uv tool` で入れた rbot は専用の環境にあるので、普段の Python からは使えないことがある。python_check で確かめ、なければ python_setup のコマンドを使う。
- フォワードテスト（dry_run、dry_run_multi）は利用者が自分の Python で実行する。MCP サーバーは起動しない。

AI が rbot を使わずに自作を始める場合は、作業するプロジェクトの CLAUDE.md や AGENTS.md に次の文を貼る。Study は 0.5.1 より後の版で使える。rbot はこれらのファイルを書き換えない。

```text
約定データの分析、戦略のバックテスト、取引所間の裁定の検証には rbot（MCP サーバー名 rbot）を使う。
コードを書く前に rbot の get_capabilities を呼び、使える機能を確認する。
戦略の改良やパラメータの調整には rbot の Study を使う。改良案は理由を付けて提案し、私が同意した範囲だけを試す。
rbot で足りない場合は、別の方法を使う前に、足りない点を私に伝える。
約定データが足りないときは、rbot が返す suggested_commands を私に見せて待つ。別の方法で取得しない。
```

### 調査手順

1. get_data_coverage に index_history と同じ引数を渡す。日ごとの件数・先頭と末尾の ID・検査状態を確認し、dataset_id を取得する。未取得や未索引の日があれば、suggested_commands に利用者がターミナルで実行する sync または index_history のコマンドを連続する日ごとにまとめて返す。MCP サーバーは取得を行わず、AI にもコマンドを実行させない。コマンドがあるときは、利用者に見せて待つよう AI に伝える next_step も付く。実行後に get_data_coverage を呼び直す。これらのコマンドで直らない日（Binance の unverified や cross_day_id_gap、Bybit・Bitbank の既存の異常ファイルなど）は needs_review に返す。Binance のみ日をまたぐ ID の連続性も検査する（id_continuity_checked）。Bitbank の ID には飛び番があり、Bybit 無期限は文字列 ID を使う。Bybit 現物は日次 CSV の行 ID を YYYYMMDD:ID として扱う。ローカルの検査で配信元の完全性までは保証できない。
   確認を省いて分析ツールを呼んだ場合や、期間内に未検証の日がある場合は、get_data_coverage を呼ぶよう伝える STALE_DATASET か INCOMPLETE_DATA のエラーになる。dataset_id は、取得したときの start と end の組だけに使える。期間を縮めるだけでも、get_data_coverage を呼び直す。
   Study の封印期間（holdout）を含む期間を調べると、どのデータツールも結果に held_back_by_study を付け、Study の名前と封印中の日付を知らせる。結果はいつもどおり返す。相場を調べるだけなら全期間を使ってよいが、戦略の改良にはその日の結果を使わない。封印していないとき、窓（from_us と to_us）が封印期間に触れないときは付かない。
2. 同じ exchange、symbol、start、end、dataset_id に from_us と to_us を加える。たとえば 2025-01-03 00:00 UTC の最初の1分は 1735862400000000 以上、1735862460000000 未満。ティック照会は一度に最大24時間。
3. 次のツールで範囲を絞る。全件をモデルに渡さずに集計できる。生の約定、ティック足、出来高足は next_after_id を次の after_id に指定し、ほかの条件を固定して続きから読む。

| 操作 | 追加引数と出力 |
|---|---|
| analyze_tick_flow | bucket_us ごとの件数、売買別数量、数量差、累積差（CVD）、出来高加重平均価格、同方向の最長連続件数、最大数量の約定。最大200区間。空区間は省略し、CVD は照会開始時にゼロ |
| get_ticks | side は Buy または Sell、min_size は基軸通貨単位の十進文字列。いずれも任意。最大200件。同時刻も元ファイルの行順を保持 |
| get_tick_bars | ticks_per_bar 件ずつ OHLC、数量、売買数量差、所要マイクロ秒に集計。末尾の未完成足は complete=false |
| get_ohlc | 任意の時間幅の四本値。interval_us に正の整数マイクロ秒を指定。from_us を起点に集計し、次ページでは next_from_us を from_us に渡す。to_us は固定 |
| get_ohlcv | 出来高付き時間足。seconds は任意の正の整数秒。開始日の UTC 0時が起点。次ページでは next_offset を offset に渡す |
| get_ohlcvv | 買い（buy）と売り（sell）を分けた時間足。それぞれに四本値、出来高、件数を返す。売買の区別は成行側（taker）。from_us、to_us、interval_us、next_from_us の使い方は get_ohlc と同じで、24時間の上限はない。片側の約定がない足は、その側の四本値が null、出来高と件数が0。出来高は丸め誤差なしで合計する |
| get_volume_bars | volume に基軸通貨の数量を十進文字列で指定。累積数量が指定値以上になった約定で足を閉じる。超過分はその足に含め、約定は分割しない。末尾で未到達なら complete=false。最大24時間 |
| get_trade_context | trade_id と前後の件数 before、after を指定。対象も含め最大200件。日をまたいでも指定期間内の約定を記録順に返す。selected_index は対象の0始まりの位置。from_us と to_us は不要 |
| analyze_market | from_us と to_us は不要。UTC または Asia/Tokyo の時間帯別分析。price_step が正の整数なら価格帯別出来高。partial=true の場合のみ検査できない日を明示して除外 |

### 条件を指定して集計する

query_trades は、期間全体の約定を絞り込み、グループに分けて集計する。結果の行だけを返すので、長い期間でも1回で済む。24時間の上限はない。CLI でも使える。例は、0.5 BTC 以上の約定を日本時間の時間帯と売買方向で分け、出来高の多い順に返す。

```json
{
  "symbol": "BTC/USDT", "start": "2025-06-01", "end": "2025-06-07",
  "dataset_id": "REPLACE_WITH_DATASET_ID",
  "group_by": ["hour", "side"], "metrics": ["count", "volume", "vwap", "size_p95"],
  "min_size": "0.5", "timezone_name": "Asia/Tokyo", "sort_by": "volume", "descending": true
}
```

| 引数 | 内容 |
|---|---|
| group_by | time（interval_us が必要。from_us が起点）、date、hour、weekday（0が月曜）、weekend、side、price_bin（price_step が必要）、size_bin（size_edges が必要）。組み合わせ可。省略すると全体で1行 |
| metrics | count、volume、buy_volume、sell_volume、delta（買い − 売り）、buy_ratio（0〜1）、notional、vwap、open、high、low、close、first_us、last_us、mean_size、std_size、max_size、mean_price、std_price、size_p1〜size_p99、price_p1〜price_p99 |
| 絞り込み | side、min_size、max_size、min_price、max_price、hours、weekdays。min はその値を含み、max は含まない |
| 並びとページ | sort_by に group_by か metrics の名前を1つ、descending で降順。続きは next_offset を offset に渡す。最大200行 |

- 数量の合計は丸め誤差なし。notional、平均、標準偏差、比率は浮動小数点で計算する。標準偏差は母標準偏差で、std_price は価格そのもののばらつき。収益率のボラティリティではない。
- 分位点は実在する値を返す（最近順位法）。p50 が中央値。
- 約定のないグループは省く。グループが100万を超えると TOO_MANY_GROUPS、分位点に使う異なる値が2,000万を超えると TOO_MANY_DISTINCT_VALUES になる。区切りを粗くするか期間を短くする。
- 受け付けるのは上の項目だけで、Polars の式、SQL、Python のコードは渡せない。

決まった項目で足りない分析は、自分の Python で scan_trades を使う。検証済みの約定を Polars の LazyFrame で返す。

```python
import polars as pl
from rbot.ai import scan_trades

trades = scan_trades("BTC/USDT", "2025-06-01", "2025-06-07")
large = trades.filter(pl.col("size") >= 1).group_by("order_side").agg(pl.len(), pl.col("size").sum())
print(large.collect())
```

列は timestamp（UTC マイクロ秒）、order_side、price、size、id。呼び出し時に全ファイルのハッシュを索引と照合し、未取得や未検証の日があれば INCOMPLETE_DATA、変わっていれば STALE_DATASET になる。Study の封印期間を含むときは警告を出す。dataset_id を渡すと、前の分析と同じデータであることも確認する。実際の読み込みは collect のときなので、その間にファイルを変更しない。

### 保存場所と容量を調べる

get_storage_info は、データの保存場所（data_root）と使用容量を返す。引数は不要。ファイルの大きさを読むだけで、変更や通信はしない。CLI でも使える。

```sh
rbot-ai get_storage_info
```

- total_bytes は全体、bytes はその内訳。archive は日次ファイルと索引、database は直近の約定を持つ SQLite、backup は修復時に残した元ファイル、capture は[採取した板](board-capture.md)、other は AI の検証結果など。単位はバイト。
- items は市場ごとの場所と容量を大きい順に返す。production が false の行はテストネットのデータ。archive_days、first_day、last_day は日次ファイルの数と最初・最後の日で、途中の欠けや中身は検査しない。検査には get_data_coverage を使う。
- disk_free_bytes は保存先ディスクの空き容量。
- 保存場所のパスは AI アプリにも渡る。パスにはユーザー名が含まれることがある。

### 採取した板を調べる

list_board_captures は、自分で採取した板の一覧を返す。analyze_board は、その1つから価格差、仲値からの幅ごとの厚み、成行の費用を集計する。採取は自分でターミナルから行う。[採取と結果の読み方](board-capture.md#分析する)

### 例　日をまたぐ90秒足

get_data_coverage で同じ exchange、symbol、start、end を指定し、取得した dataset_id を使う。次の引数で get_ohlc を呼ぶと、2025年6月1日 23:58:20 UTC から翌日 00:02:55 UTC までを集計する。

```json
{
  "symbol": "BTC/USDT", "start": "2025-06-01", "end": "2025-06-02",
  "dataset_id": "REPLACE_WITH_DATASET_ID",
  "from_us": 1748822300000000, "to_us": 1748822575000000,
  "interval_us": 90000000, "limit": 50
}
```

250ミリ秒足は 250000、7分足は 420000000 を指定する。from_us と to_us を省略すると対象期間全体になる。from_us ちょうどは含み、to_us ちょうどは含まない。日付が変わっても足を区切り直さない。無約定区間は省略し、終了時刻で短くなった足は complete=false とする。上の例では最後の5秒が該当する。価格は十進文字列。既定50件、最大200件。

### 戦略案を検証する

validate_strategy_plan に次の JSON を渡す。Bitbank・Bybit の現物では plan 内に exchange も指定する。capital は決済通貨単位（BTC/JPY なら円）とする。dataset_id は対象期間の実際の値を入れる。数値は操作例。MCP での評価は既定で無効。上のサーバー設定に `"env": {"RBOT_AI_EVALUATE":"1"}` を追加して起動し、同じ引数を evaluate_strategy_plan に渡すと、ローカルで再生して結果を保存する。

```json
{
  "plan": {
    "strategy":"spot_breakout_v1", "symbol":"BTC/USDT",
    "start":"2025-01-03", "split":"2025-01-04", "end":"2025-01-04",
    "dataset_id":"REPLACE_WITH_DATASET_ID",
    "lookback":3, "hold_hours":2, "hours_utc":[0,1,2,3,4,5],
    "min_buy_pct":55, "capital":"10000", "quantity":"0.001",
    "fee_bps":10, "slippage_bps":2, "min_trades":5, "max_drawdown_pct":10
  }
}
```

- Runner.back_test の on_backtest_trade(trade) は初期化中も含めて全約定を受け取る。従来の on_tick は変更していない。この節の検証対象は組み込みの現物買い戦略のみ。
- 確定した UTC 1時間足の終値が直前 lookback 本の高値を超えれば、次の時間帯の最初の約定から買う。候補はさらにエントリー時刻と確定足の買い数量比率で絞る。買い数量比率の下限 min_buy_pct はその値を含む。任意の上限 max_buy_pct はその値を含まない。例えば 0 と 55 を指定すると、買い数量が55%以上の足を見送る。基準戦略は両フィルターを外す。全量購入から hold_hours 後の最初の約定から売る。
- 仮想約定は各ティックの数量を上限とし、残量を次へ繰り越す。観測価格に不利な方向のスリッページと手数料を適用する。Session の注文処理とは独立した簡易モデルで、板、取引所の最小発注条件、通信遅延は再現しない。
- split は評価期間の最初の日。start より後、end 以前を指定する。split で資産とポジションをリセットし、過去の指標は引き継ぐ。期末は最終価格で時価評価する。return_ratio と max_drawdown は比率、損益と手数料は決済通貨単位。評価期間で両案が最低取引数に達し、候補の収益率が基準を上回り、最大下落率が許容内なら historical_criteria_met。以前の実行期間と評価期間が重なる新しい案は exploratory_only。事前の閲覧履歴は追跡しないため、未使用期間の確保は別途必要。
- end の日を含まなかった版で保存した実行も、list_runs、trace_order、compare_runs では今の表し方（end の日を含む）に直して返す。
- list_runs、trace_order、compare_runs は既定では同じ保存先の ai-research.sqlite に記録した組み込み戦略を参照する。自作戦略は list_runs の source="runner" で一覧でき、その run_id を compare_runs に渡せる。[実行記録](run-records.md)を参照。時間切れや失敗で終わった組み込み戦略の実行は failed_attempts に出る。評価の応答の trials は、同じ市場と重なる期間で評価した計画の数。trace_order の order_id は期間・戦略ごとに1から始まる。各仮想約定の trade_id を get_ticks で照合できる。組み込み戦略どうしの比較は、最初に注文が異なる箇所を返す。自作戦略（source="runner"）の比較は注文の差を返さず、パラメーター、成績の差、試行回数を返す。Study が holdout にしている期間に触れる計画は、保存済みの結果も含めて評価せず、HELD_BACK_BY_STUDY を返す。
- 評価は固定コードの別プロセスで行う。制限は実時間180秒、macOS と Linux の CPU 150秒、Linux の仮想メモリ4 GiB、保存100実行、各戦略・期間1万約定。作業コピーは10 GB と空き容量の半分の小さい方まで。大規模データでは短い期間から試す。サーバー起動時に管理者が RBOT_AI_LONG_REPLAY=1 を指定すると実時間720秒、macOS と Linux の CPU 600秒まで延長できる。MCP クライアント側も応答待ちの時間を調整する。OS レベルの通信遮断は行わない。実行失敗や件数不足を利益の証拠として扱わない。

### 2つの市場を比べる

同じコインの2市場を対象にする。それぞれ同じ期間で get_data_coverage を呼び、dataset_id を取得しておく。

analyze_spread は両市場の直近の約定価格を時刻順に比べ、最大200区間（最大24時間）の比率を返す。ratio は `価格a ÷（価格b × quote_rate）`。両方の価格が max_price_age_us 以内のときだけ集計し、low、high、close には根拠の約定 ID を付ける。from_us の直前の価格も、期限内なら使う（期間 start 以後、最大24時間前まで。件数 trades には数えない）。約定価格の比較なので、気配の差、手数料、数量は含まない。

```json
{
  "legs": [
    {"exchange":"bitbank", "symbol":"BTC/JPY", "dataset_id":"REPLACE"},
    {"exchange":"bybit", "symbol":"BTC/USDT:USDT", "dataset_id":"REPLACE"}
  ],
  "start":"2026-12-03", "end":"2026-12-04", "quote_rate":"160",
  "from_us":1796256000000000, "to_us":1796259600000000, "bucket_us":600000000
}
```

売買の検証は two_venue_spread_v1 を validate_strategy_plan に渡す。実行は1市場の戦略と同じく `RBOT_AI_EVALUATE=1` のサーバーで evaluate_strategy_plan を使う。注文は送らない。数値は操作例。

```json
{
  "plan": {
    "strategy":"two_venue_spread_v1",
    "legs": [
      {"exchange":"bitbank", "symbol":"BTC/JPY", "dataset_id":"REPLACE", "fee_bps":10, "slippage_bps":1},
      {"exchange":"bybit", "symbol":"BTC/USDT:USDT", "dataset_id":"REPLACE", "fee_bps":5, "slippage_bps":1}
    ],
    "start":"2026-12-03", "split":"2026-12-04", "end":"2026-12-04",
    "capital":"10000000", "quantity":"0.01", "quote_rate":"160",
    "lookback_min":30, "entry_bps":20, "exit_bps":2, "hold_sec":1800,
    "max_price_age_sec":10, "latency_ms":300, "min_trades":5, "max_drawdown_pct":20
  }
}
```

- 1分ごとに価格の比を記録し、直近 lookback_min 分の平均を基準にする。比が基準から entry_bps 以上離れたら、割高な市場で売り、割安な市場で同じ数量を買う。exit_bps 以内に戻るか、hold_sec が過ぎたら両方を閉じる。どちらかの価格が max_price_age_sec より古い間は新規に入らない。記録が基準期間の半分に満たないときも入らない。
- capital は1番目の市場の決済通貨建て。決済通貨が違うときは quote_rate（2番目の通貨1単位が1番目の通貨でいくらか）が必要。期間中は一定とみなすため、為替の変動による損益は含まない。
- 約定は [back_test_multi](multi-market-backtest.md) のモデルを使い、latency_ms と約定数量の上限を適用する。slippage_bps は銘柄別の既定スリッページに上乗せする。売る側は在庫または証拠金がある前提。資金調達料、借入費用、送金は含まない。
- 結果の candidate が条件どおりの検証、base は手数料、slippage_bps、数量上限なし、遅延1ミリ秒の理想的な場合。差が執行の影響になる。max_unhedged_size と unhedged_seconds は、片側だけ約定していた最大数量と合計時間。
- 期間ごとに資産、ポジション、基準を最初から作り直す。評価期間で candidate の利益がプラス、min_trades 回以上完了、最大下落率が許容内なら historical_criteria_met。以前の実行と評価期間が重なれば exploratory_only（a と b を入れ替えても同じ市場の組として扱う）。
- trace_order の注文は leg（a は1番目、b は2番目の市場）と、判断時の価格と経過時間を持つ。
- 仮想約定が各条件・期間で1万件を超えると、結果は inconclusive、reason は FILL_LIMIT になる。entry_bps を上げるか期間を短くする。
- 約定が多い市場は時間がかかる。制限時間を超えたら期間を短くするか、RBOT_AI_LONG_REPLAY=1 で起動する。
