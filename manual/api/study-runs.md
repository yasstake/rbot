# runs と Study

[API マニュアル](README.md)

> 0.5.1 より後の版で使えます。考え方と使い方の流れは[実行記録と Study](../run-records.md)にあります。

## runs

```python
from rbot import runs
```

| 関数 | 意味 |
|---|---|
| `runs.list_runs(offset=0, limit=50, agent=None, study=None)` | 実行の一覧。新しい順。`status` は `running`、`completed`、`interrupted`、`failed` |
| `runs.get_run(run_id)` | 1件の全記録。ID は先頭の8文字でもよい |
| `runs.compare_runs(base_run_id, candidate_run_id)` | 2件の違い。条件が違って比べられないときは、理由を `not_comparable` に入れる。`changed_files` は内容の違う自作ファイルの名前（記録がない以前の実行では `None`） |

## Study

```text
Study(name, *, start, evaluate_from, holdout_from, end, exchange=None, market=None,
      markets=None, rates=None, max_trials=50, require_approval=True, **fill_model)
```

| 引数 | 意味 |
|---|---|
| `name` | 名前。同じ名前で作ると続きになる |
| `start`、`evaluate_from`、`holdout_from`、`end` | 期間の区切り。`"YYYY-MM-DD"`（UTC）。`end` の日を含む |
| `exchange`、`market` | 1市場のとき |
| `markets` | 複数市場のとき。`{"名前": (exchange, market)}` |
| `rates` | 決済通貨が違うときの換算率。`{"名前": "150"}` |
| `max_trials` | 試せる設定の数の上限 |
| `require_approval` | `False` なら提案と承認が要らない。AI を使わず、自分だけで試す人のためのもの |
| `market_order_price_slip` | 成行を不利にする値幅。1市場なら数値、複数市場なら `{"名前": 5}`。[計算と使い方](../backtest-concepts.md#成行の価格とスリッページ) |
| `order_latency_ms`、`cap_to_trade_volume`、`max_price_age_sec` | 複数市場のときだけ。[約定モデル](../multi-market-backtest.md#約定モデル) |

期間、市場、約定の条件は、同じ名前の Study では後から変えられません。

| メソッド | 意味 | 利用者の許可 |
|---|---|---|
| `propose(change, reason, tries, params=None, code=False)` | 改良案を保存する。何も実行しない。`text` を利用者に見せる | 不要 |
| `approve(proposal, user_words)` | 案の範囲と回数を許可する。`user_words` は利用者の返事 | **返事をもらってから呼ぶ** |
| `reject(proposal, user_words="")` | 案を取り下げる | |
| `run(agent, note=None)` | 探索と検証の期間で試す | **承認された案の範囲だけ** |
| `final(agent, user_words="", note=None, force=False)` | 封印期間を開き、1つの候補を確かめる | **必要** |
| `report()` | 試した数、候補、合否、次にすること | 不要 |

`params` には、変えてよい値を一覧 `[30, 45]` か範囲 `{"min": 20, "max": 60}` で書きます。戦略を最初に試すときや、コードを変えるときは `code=True` にします。

範囲を外れた `run` と、返事（`user_words`）のない `final` は `PermissionError` になります。`require_approval=False` で作った Study では、どちらの確認も行いません。`final` を開けるのは1つの候補だけです。

## rbot.study の関数

| 関数 | 意味 |
|---|---|
| `study.list_studies()` | Study の一覧 |
| `study.report(name)` | `Study.report()` と同じ。オブジェクトを作らずに読める |
| `study.release(name)` | 封印をやめる。その Study では候補を確かめられなくなる |
| `study.clear_unfinished(name)` | 強制終了した実行の予約を消す。動いている実行がないことを確かめてから使う |
| `study.luck(tries, days)` | 実力のない戦略を `tries` 通り試したときの、一番良い日次シャープ比の目安 |

`from rbot import study` で読み込みます。
