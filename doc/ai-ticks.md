# 全ティックを使うローカル MCP

保存した個々の約定を、取引所の約定 ID と UTC マイクロ秒で照会できる。たとえば AI に次のように依頼する。

> BTC/USDT の指定した1分間を1秒ごとに集計して、売り数量が最も多かった秒を特定して。その前後を100約定ごとのティック足で比べて、最大の約定と同時刻の取引を記録順に見せて。データ不足なら理由を教えて。

履歴系 API は下表の全市場で使える。exchange を省略すると従来どおり binance になる。市場は統一シンボルで区別する。

| exchange | symbol の例 | 約定データ・四本値・各種集計 | spot_breakout_v1 |
|---|---|---|---|
| binance | BTC/USDT | 現物 | 対応 |
| bitbank | BTC/JPY | 現物 | 対応 |
| bybit | BTC/USDT | 現物 | 対応 |
| bybit | BTC/USDT:USDT | リニア無期限 | 対象外 |

list_markets の ai_history_supported と ai_strategy_supported は AI 用の対応範囲を示す。Bybit 現物の公開 CSV は CLI 専用のデコーダーで処理する。通常の Rust アダプターの archive 対応と区別する。公開ファイルの有無は銘柄・日付で異なる。板の厚み、指値の待ち行列、発注者の同一性は約定履歴から特定できない。

## 導入

GitHub Release のビルド済み wheel から導入する例（macOS または Linux、Python 3.10 以上）。Rust は不要。対応環境とソースからの導入は [インストール手順](../README.md#インストール) を参照。

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install --find-links https://github.com/yasstake/rbot/releases/expanded_assets/v0.4.0a1 "rbot[ai]==0.4.0a1"
rbot-ai list_markets '{"exchange":"binance","symbol":"BTC/USDT"}'
rbot-ai index_history '{"symbol":"BTC/USDT","start":"2025-01-03","end":"2025-01-05"}'
```

既存の rbot 保存先を使う。変更するときは CLI と MCP の両方で同じ RBOT_DB_ROOT を指定する。index_history は通信せず、日次ファイルを検査して隣に索引を作る。対象は開始日を含み終了日を含まない UTC の完了日（最大366日）。同じ保存先での同時更新は避ける。

不足分を取得する場合に限り、CLI で次を実行する。Binance の sync は既存の [repair_data](archive-repair.md) で欠損・異常日を取得する。旧形式の unverified は自動交換しない。max_bytes は銘柄別の取得開始前の停止目安で、最終日の取得やバックアップにより超過し得る。自動スケジュールは設定しない。

```sh
rbot-ai sync '{"symbol":"BTC/USDT","start":"2025-01-03","end":"2025-01-05","max_bytes":10000000000}'
```

Bybit と Bitbank の sync は、欠けている日の公開ファイルを取得し、行の時刻順・対象日・売買方向・正の価格と数量・日内の ID 重複を検査して保存する。既存の異常ファイルは自動上書きしない。日付付き ID がない Bybit 現物の既存ファイルは unverified とする。

```sh
rbot-ai sync '{"exchange":"bitbank","symbol":"BTC/JPY","start":"2025-06-01","end":"2025-06-02"}'
rbot-ai sync '{"exchange":"bybit","symbol":"BTC/USDT","start":"2025-06-01","end":"2025-06-02"}'
rbot-ai sync '{"exchange":"bybit","symbol":"BTC/USDT:USDT","start":"2025-06-01","end":"2025-06-02"}'
```

## MCP 接続

rbot-ai mcp_config は、実行した rbot-ai の絶対パスを埋めた登録手順を表示する。設定ファイルは変更しない。RBOT_DB_ROOT を指定して実行すると、その保存先も設定に含める。仮想環境の場所を変えたときは再実行して登録し直す。

```sh
rbot-ai mcp_config                     # 全クライアント分を表示
rbot-ai mcp_config claude-code | sh    # Claude Code に登録（macOS・Linux）
```

クライアント名は claude-code、claude-desktop、chatgpt、codex。Claude Code に登録済みの場合は、先に `claude mcp remove --scope user rbot` を実行する。

手で書く場合の stdio 設定例。command は仮想環境の実際の絶対パスに置き換える。API キーは不要。rbot-ai は RBOT_PUBLIC_ONLY を設定し、取引所の鍵を読み込まない。履歴取得、任意コード、実注文のツールは公開しない。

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

### 調査手順

1. get_data_coverage に index_history と同じ引数を渡す。日ごとの件数・先頭と末尾の ID・検査状態を確認し、dataset_id を取得する。未取得や未索引の日があれば、suggested_commands に利用者がターミナルで実行する sync または index_history のコマンドを連続する日ごとにまとめて返す。MCP サーバーは取得を行わず、AI にもコマンドを実行させない。実行後に get_data_coverage を呼び直す。これらのコマンドで直らない日（Binance の unverified や cross_day_id_gap、Bybit・Bitbank の既存の異常ファイルなど）は needs_review に返す。Binance のみ日をまたぐ ID の連続性も検査する（id_continuity_checked）。Bitbank の ID には飛び番があり、Bybit 無期限は文字列 ID を使う。Bybit 現物は日次 CSV の行 ID を YYYYMMDD:ID として扱う。ローカルの検査で配信元の完全性までは保証できない。
2. 同じ exchange、symbol、start、end、dataset_id に from_us と to_us を加える。たとえば 2025-01-03 00:00 UTC の最初の1分は 1735862400000000 以上、1735862460000000 未満。ティック照会は一度に最大24時間。
3. 次のツールで範囲を絞る。全件をモデルに渡さずに集計できる。生の約定、ティック足、出来高足は next_after_id を次の after_id に指定し、ほかの条件を固定して続きから読む。

| 操作 | 追加引数と出力 |
|---|---|
| analyze_tick_flow | bucket_us ごとの件数、売買別数量、数量差、累積差（CVD）、出来高加重平均価格、同方向の最長連続件数、最大数量の約定。最大200区間。空区間は省略し、CVD は照会開始時にゼロ |
| get_ticks | side は Buy または Sell、min_size は基軸通貨単位の十進文字列。いずれも任意。最大200件。同時刻も元ファイルの行順を保持 |
| get_tick_bars | ticks_per_bar 件ずつ OHLC、数量、売買数量差、所要マイクロ秒に集計。末尾の未完成足は complete=false |
| get_ohlc | 任意の時間幅の四本値。interval_us に正の整数マイクロ秒を指定。from_us を起点に集計し、次ページでは next_from_us を from_us に渡す。to_us は固定 |
| get_ohlcv | 出来高付き時間足。seconds は任意の正の整数秒。開始日の UTC 0時が起点。次ページでは next_offset を offset に渡す |
| get_volume_bars | volume に基軸通貨の数量を十進文字列で指定。累積数量が指定値以上になった約定で足を閉じる。超過分はその足に含め、約定は分割しない。末尾で未到達なら complete=false。最大24時間 |
| get_trade_context | trade_id と前後の件数 before、after を指定。対象も含め最大200件。日をまたいでも指定期間内の約定を記録順に返す。selected_index は対象の0始まりの位置。from_us と to_us は不要 |
| analyze_market | from_us と to_us は不要。UTC または Asia/Tokyo の時間帯別分析。price_step が正の整数なら価格帯別出来高。partial=true の場合のみ検査できない日を明示して除外 |

### 例　日をまたぐ90秒足

get_data_coverage で同じ exchange、symbol、start、end を指定し、取得した dataset_id を使う。次の引数で get_ohlc を呼ぶと、2025年6月1日 23:58:20 UTC から翌日 00:02:55 UTC までを集計する。

```json
{
  "symbol": "BTC/USDT", "start": "2025-06-01", "end": "2025-06-03",
  "dataset_id": "REPLACE_WITH_DATASET_ID",
  "from_us": 1748822300000000, "to_us": 1748822575000000,
  "interval_us": 90000000, "limit": 50
}
```

250ミリ秒足は 250000、7分足は 420000000 を指定する。from_us と to_us を省略すると対象期間全体になる。get_ohlc と get_ohlcv は開始を含み終了を含まない。日付が変わっても足を区切り直さない。無約定区間は省略し、終了時刻で短くなった足は complete=false とする。上の例では最後の5秒が該当する。価格は十進文字列。既定50件、最大200件。

### 戦略案を検証する

validate_strategy_plan に次の JSON を渡す。Bitbank・Bybit の現物では plan 内に exchange も指定する。capital は決済通貨単位（BTC/JPY なら円）とする。dataset_id は対象期間の実際の値を入れる。数値は操作例。MCP での評価は既定で無効。上のサーバー設定に `"env": {"RBOT_AI_EVALUATE":"1"}` を追加して起動し、同じ引数を evaluate_strategy_plan に渡すと、ローカルで再生して結果を保存する。

```json
{
  "plan": {
    "strategy":"spot_breakout_v1", "symbol":"BTC/USDT",
    "start":"2025-01-03", "split":"2025-01-04", "end":"2025-01-05",
    "dataset_id":"REPLACE_WITH_DATASET_ID",
    "lookback":3, "hold_hours":2, "hours_utc":[0,1,2,3,4,5],
    "min_buy_pct":55, "capital":"10000", "quantity":"0.001",
    "fee_bps":10, "slippage_bps":2, "min_trades":5, "max_drawdown_pct":10
  }
}
```

- Runner.back_test の on_backtest_trade(trade) は初期化中も含めて全約定を受け取る。従来の on_tick は変更していない。検証対象は組み込みの現物買い戦略のみ。
- 確定した UTC 1時間足の終値が直前 lookback 本の高値を超えれば、次の時間帯の最初の約定から買う。候補はさらにエントリー時刻と確定足の買い数量比率で絞る。買い数量比率の下限 min_buy_pct はその値を含む。任意の上限 max_buy_pct はその値を含まない。例えば 0 と 55 を指定すると、買い数量が55%以上の足を見送る。基準戦略は両フィルターを外す。全量購入から hold_hours 後の最初の約定から売る。
- 仮想約定は各ティックの数量を上限とし、残量を次へ繰り越す。観測価格に不利な方向のスリッページと手数料を適用する。Session の注文処理とは独立した簡易モデルで、板、取引所の最小発注条件、通信遅延は再現しない。
- split で資産とポジションをリセットし、過去の指標は引き継ぐ。期末は最終価格で時価評価する。return_ratio と max_drawdown は比率、損益と手数料は決済通貨単位。評価期間で両案が最低取引数に達し、候補の収益率が基準を上回り、最大下落率が許容内なら historical_criteria_met。以前の実行期間と評価期間が重なる新しい案は exploratory_only。事前の閲覧履歴は追跡しないため、未使用期間の確保は別途必要。
- list_runs、trace_order、compare_runs は同じ保存先の ai-research.sqlite に記録した組み込み戦略だけを参照する。trace_order の order_id は期間・戦略ごとに1から始まる。各仮想約定の trade_id を get_ticks で照合できる。比較は最初に注文が異なる箇所を返す。
- 評価は固定コードの別プロセスで行う。制限は実時間180秒、macOS と Linux の CPU 150秒、Linux の仮想メモリ4 GiB、保存100実行、各戦略・期間1万約定。作業コピーは10 GB と空き容量の半分の小さい方まで。大規模データでは短い期間から試す。サーバー起動時に管理者が RBOT_AI_LONG_REPLAY=1 を指定すると実時間720秒、macOS と Linux の CPU 600秒まで延長できる。MCP クライアント側も応答待ちの時間を調整する。OS レベルの通信遮断は行わない。実行失敗や件数不足を利益の証拠として扱わない。
