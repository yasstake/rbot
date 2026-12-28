# 実行記録と Study

[目次](README.md)

> このページの機能は 0.5.1 より後の版で使える。[対象の版](README.md#対象の版)

同じデータで設定を変えて何度も試し、一番良い結果だけを選ぶと、偶然の成績を実力と取り違えやすい。rbot は「何を、どのデータで、どの設定で、何通り目に試したか」を自動で残す。

分かるのは過剰最適化の疑いまで。良い結果が本物だと証明するものではない。

## 残る記録

`back_test`、`back_test_multi`、`dry_run`、`dry_run_multi`、`real_run` のすべてで残る。

```python
session = Runner().back_test(exchange=exchange, market=market, agent=agent, start_time=start, end_time=end,
                             evaluate_from=split, note="損切りを追加", log_file="run.log")
session.run_info            # 何を実行したかの辞書
session.run_info["result"]  # 結果
```

| 項目 | 内容 |
|---|---|
| `agent` | クラス名、コードとファイルのハッシュ、使った自作ファイルの一覧 `files`、git のコミットと未コミット変更の有無、`params` |
| `markets` | 取引所、銘柄、手数料率、成行に使った `market_order_price_slip`（引数で指定した値、なければカタログの値）、使った日数、欠けた日、データの指紋 |
| `fill_model` | `order_latency_ms`、`cap_to_trade_volume`、`max_price_age_sec`。注文をすぐ反映する実行には、その印 `orders_settle` も付く。対象は `back_test`、`dry_run` と、`order_latency_ms=0` と `cap_to_trade_volume=False` の両方を指定した複数市場の実行。どちらか一方だけなら付かず、以前の記録と同じ設定として数える。0.5.1 より後の開発版で取った古い記録にはこの印がないので、同じ設定でも別の設定と数える。実注文では None |
| `settings`、`period` | 指定した期間、`evaluate_from`、バックテストで再生した期間（終わりは含まない） |
| `environment` | rbot と Python の版、`catalog`（内蔵の銘柄カタログのハッシュ。手数料率や注文の刻みなどが同じ版かを確かめる）。OS や機種など PC の情報は残さない |
| `result` | 状態、例外の型、損益、注文数、約定数、建玉、下の表の値、試行回数 `trials` |

| `result` の値 | 意味 |
|---|---|
| `profit`、`total_profit` | 手数料を引く前と引いた後の実現損益 |
| `marked_profit` | 建玉を最後の約定価格で評価して加えた、手数料控除後の損益 |
| `max_drawdown` | `marked_profit` がそれまでの最高値から下がった最大の幅。率ではなく金額 |
| `daily` | UTC の日ごとの `[日付, marked_profit, 建玉]` |
| `periods` | `evaluate_from` の前 `explore` と後 `evaluate` の成績。指定しなければ None |

金額は文字列で、単位は `quote_currency`。建玉の変化は `session.log.orders` の `position` 列にある。

- **パラメーター**は `agent.params`（辞書か dataclass）に入れる。なければ公開属性の数値、文字列、真偽値などを開始時に拾う。実行中に変わる属性を持つ Agent を使い回すと別の設定に見えるので、`params` を使う。記録できない属性の名前は `params_unrecorded` に残る。
- **同じ設定か確かめられない値**の名前は `agent.not_compared` に残る。101要素以上のリスト、200文字を超える文字列、伏せた値、配列やモデル、コードが使う自作クラスのオブジェクトなどが当たる。一つでもあれば、その実行は毎回別の設定と数える。
- **コードのハッシュ**には、コールバックが使う関数、クラス属性、モジュールの定数、デコレーターの中の関数も入る。コメントや書式の変更では変わらない。Python の版が違えば変わる。ノートブックでも使える。
- **複数のファイルに分けたコード**は、Agent のファイルから `import` をたどり、読み込まれる自作ファイルをすべてハッシュに入れる。関数の中の `import` や、部品がさらに読み込む部品も含む。`agent.files` には `{"bot.py": "ハッシュ", "pkg/tools.py": "ハッシュ"}` の形で残る。フォルダーの場所と、インストールしたライブラリは残さない。
  - Agent のファイル自身は、実行期間などを書くことが多いので、Agent が使う部分だけをコードのハッシュに入れる。部品のファイルは全体を入れるので、使っていない関数を直しても別の設定になる。グラフの描画など戦略と関係のない部品は、起動用のファイルを分けて、そこから読み込む。
  - `import_module(".signal", "pkg")` のように名前と基準のパッケージが文字列で書いてあればたどる。`import_module(name)` のように実行するまで決まらない読み込みはたどれないので、`not_compared` に残る。ノートブックの `import_module` も同じ。
  - JSON や CSV などのデータファイルはたどらない。設定ファイルの値は `params` に入れる。
  - ハッシュは実行時のファイルから計算する。ノートブックでは、部品を直したらカーネルを再起動してから実行する。
- **秘密情報**は残さない。名前に key、secret、token、password などを含む値と、API キーと同じ文字列を含む値は `***` にする。`note`、提案の文、利用者の返事も、API キーと同じ部分を `***` にする。照合する API キーは、環境変数と `~/.rusty-bot/.env` にあるもの。`RBOT_PUBLIC_ONLY=1` では `.env` を読まないので、環境変数だけと照合する。それ以外の秘密は見分けられないので書かない。例外は型だけを残す。ソース本文も残さない。
- **データの指紋**は日次ファイルの大きさと末尾 64 KB から計算する。全体は読まないので、改ざんがないことの証明にはならない。

### ログファイル

`log_file` を指定すると、先頭行に実行の内容、最後の行に結果が入る。`result` が None のログは、途中で強制終了した実行か、まだ動いている実行。`Logger().restore(path)` で読み戻し、`run_info` で見られる。以前のログも読める（`run_info` は None）。新しいログは以前の版でも読める。

複数市場では市場ごとに1ファイルになる。`run.log` と市場名 `BTC/JPY` なら `run-BTC_JPY.log`。

## 実行の一覧と試行回数

全実行がデータ保存先の `runs.sqlite` に残る。残したくない実行は `record=False` にする。保存に失敗しても警告だけで、実行は止まらない。ただし `runs.sqlite` を読めないと、Study の holdout に触れるかを確かめられないので、バックテストを始めずエラーにする。

バックテストの後、標準エラー出力に次の行が出る。

```text
rbot: run 7f3a12bc, TrendAgent: setting 38 of this strategy on this data, 52 on this market and period.
```

「この戦略を、同じ市場の重なる期間で試すのは38通り目。戦略名を問わず、この市場と期間では52通り目」という意味。コード、パラメーター、約定モデル、手数料率のどれかが違えば別の設定と数える。同じ設定の再実行、例外で終わった実行、dry run、実取引は数えない。

```python
from rbot import runs
runs.list_runs(agent="TrendAgent")   # 新しい順
runs.get_run("7f3a12bc")             # 1件の全記録
runs.compare_runs(base_id, candidate_id)
```

`compare_runs` は、市場、期間、`execute_time`、実際に再生した範囲、データ、費用、約定モデルのどれかが違うと、項目名を `not_comparable` に入れ、損益の差を返さない。`params` は違う値を `{"bars": {"base": 30, "candidate": 45}}` の形で返す。片方にしかないパラメーターは、その側だけが入る。`changed_files` は内容の違う自作ファイルの名前（コメントだけの違いも含む）。ファイルの記録がない以前の実行では None。

別の PC、別のデータ保存先、`record=False`、この機能より前の実行は数えられない。

## Study: 探索と検証を分ける

`rbot.Study` は保存済みの期間を3つに分ける。理由は[バックテストの考え方](backtest-concepts.md#期間を3つに分ける)にある。

| 期間 | 使い方 |
|---|---|
| explore | 設定を選ぶ。何度でも見てよい |
| evaluate | explore だけに合わせていないかを確かめる。見るたびに価値が減る |
| holdout | 鍵をかける。最後に1つの候補だけを1回確かめる |

```python
from rbot import Study

study = Study("breakout", exchange=exchange, market=market,
              start="2026-08-01", evaluate_from="2026-10-15", holdout_from="2026-11-20", end="2026-12-20",
              max_trials=50)
p = study.propose(change="直近30〜60分の高値を超えたら買う", reason="値幅を抜けた後に動きが続くことがある",
                  tries=4, code=True, params={"bars": [30, 45, 60], "size": ["0.001"]})
print(p["text"])                             # 利用者に見せる
study.approve(p["id"], "はい、試してください")   # 返事をもらってから
study.run(BreakoutAgent({"bars": 30, "size": "0.001"}), note="最初の案")
print(study.report()["next_step"])
study.final(BreakoutAgent({"bars": 30, "size": "0.001"}), user_words="はい、開いてください")
```

- 日付は UTC で、`end` の日を含む。全部の日のデータが必要。
- 複数市場は `exchange` と `market` の代わりに `markets` を渡す。決済通貨が違えば `rates` で換算率を渡す。最大下落率は市場ごとの値の合計なので、実際より大きめに出る。
- 同じ名前で作り直すと続きになる。分け方、約定モデル、市場に付けた名前と並び順は後から変えられない。
- `run` は、承認された提案の範囲（変えてよいパラメーター、コード変更の可否、回数）を外れると `PermissionError` になる。試したことのある設定の再実行は回数を使わない。
- `not_compared` がある Agent は再実行と見なさず、毎回承認と回数が要る。`final` は受け付けない。値を短い数値や文字列にして `params` に入れる。
- `max_trials` を使い切ると、新しい設定は試せない。同じ設定の再実行はできる。Study の外で同じ市場と期間を試した回数も含む。
- `run` は残り回数を、`final` は holdout を、始める前に予約する。並列に動かしても残り1回を二重に使ったり、別々の候補で holdout を開いたりできない。例外で終われば予約は戻る。ただし `final` が約定を1件でも読んだ後に止まると、部分的な結果を見た可能性があるので、同じ候補だけがやり直せる。
- 回数は、結果を `runs.sqlite` に保存するのと同時に使う。最後まで動いても結果を保存できなければエラーになり、予約は残る。同じ Agent でやり直せる。
- 強制終了した実行の予約は `report()["unfinished"]` に残る。予約を消すときは、動いている実行がないことを確かめて `rbot.study.clear_unfinished("breakout")`。
- 鍵がかかっている間は、holdout に触れるバックテストをどこから実行しても `ValueError` になる。`execute_time` で終わる実行は、最初の約定から数えるので期間を少し超えることがある。その場合も holdout の手前で止まる。再生する日が分からないときも `ValueError` になる。ただし、Study を作る前に始まっていたバックテストは止められない。同じ市場のバックテストが終わってから Study を作る（`record=False` のものも同じ）。使うのをやめるときは `rbot.study.release("breakout")`。
- 自分だけで使い、承認が要らなければ `require_approval=False`。

候補が合格する条件は `checks` に出る。

| 条件 | 内容 |
|---|---|
| `enough_fills`、`enough_days` | explore の約定が30件以上、explore と evaluate に各5日以上 |
| `explore_profit`、`evaluate_profit` | どちらの期間も `marked_profit` が正 |
| `explore_beats_luck` | explore の日次 Sharpe 比が、実力のない戦略を同じ回数だけ試したときの最高値の期待値を超える |

最後の条件は試行が互いに独立で、日次損益が正規分布に近いと仮定した目安。似た設定ばかりなら厳しめに、損益に極端な日があると精度が落ちる。

## AI に改良を任せる

AI には `get_capabilities` の `improve_strategy` がこの手順を伝える。

1. AI は改良案を進んで出す。提案するだけなら許可は要らず、何も実行しない。
2. 案には変更点、理由、変えてよい範囲、使う回数を付ける。AI は `text` を見せて返事を待つ。
3. 許可が出たら、その範囲の中だけで試す。
4. 範囲や回数を超えるときと、holdout を開くときは、改めて許可を求める。
5. 結果には必ず試行回数を添える。合格しなければ、そう報告して終わる。

MCP では `get_study` で提案、試行、合否、次にすることを見られる。`list_runs` と `compare_runs` は `source="runner"` と実行 ID で自作戦略にも使える。

**限界**: 鍵と承認は間違いを防ぐ仕組みで、意図的な回避は防げない。AI が利用者の代わりに `approve` を呼んだり、データツールで holdout の約定を見たりすることは技術的に可能。MCP のデータツールは、封印中の日を含む結果に注意（`held_back_by_study`）を付けるが、止めはしない。`report()["proposals"]` の `user_words` に、AI が記録した利用者の返事が残るので確かめられる。

holdout でも利益が出たら、次は `dry_run` か `dry_run_multi` で、まだ誰も見ていない相場で試す。
