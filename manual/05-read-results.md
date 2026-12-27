# 5. 結果を読む

前へ: [バックテストを実行する](04-first-backtest.md) ｜ [目次](README.md) ｜ 次へ: [模擬実行で確かめる](06-dry-run.md)

損失の原因を、注文の記録から調べます。

## 手順

### 5-1. 注文の記録を表示する

`run_backtest.py` の最後に足して、もう一度実行します。

```python
orders = session.log.orders
print("約定の件数:", len(orders))
print("手数料の合計:", orders["fee"].sum(), "円")
print(orders.select("update_time", "order_side", "execute_price", "execute_size", "profit", "fee", "sum_profit"))
```

`session.log.orders` は Polars の DataFrame で、注文の動きが1行ずつ入っています。

| 列 | 意味 |
|---|---|
| `update_time` | 時刻（UTC） |
| `order_side` | `Buy` か `Sell` |
| `execute_price`、`execute_size` | 約定した価格と数量 |
| `profit` | 建玉を閉じて確定した損益（手数料を引く前） |
| `fee` | 手数料 |
| `sum_profit` | 手数料を引いた損益の累計 |

### 5-2. 原因を計算する

この例では580回約定し、手数料は合計で約5,407円でした。

- 1回の約定は 0.001 BTC、約9,000円分
- 成行の手数料は 0.1% なので、1回あたり約9円
- 580回 × 約9円 ≒ 5,400円

値動きで得た124円では足りません。**売買の回数が多すぎる**ことが原因です。往復で0.2%、さらに成行の不利な価格のぶんを超えて動く場面だけを狙わなければ、この戦略は勝てません。

### 5-3. 損益の種類を区別する

| 値 | 手数料 | 残った建玉の含み損益 |
|---|---|---|
| `session.profit` | 引く前 | 含まない |
| `session.total_profit` | 引いた後 | 含まない |
| `session.run_info["result"]["marked_profit"]` | 引いた後 | 最後の約定価格で評価して含む |

`total_profit` は引いた後の値なので、手数料をもう一度引かないでください。最後に建玉が残っているときは、`total_profit` だけでは本当の成績が分かりません。`run_info` は 0.5.1 より後の版で使えます。

## 良い結果が出たときこそ注意

設定を何度も変えて一番良い結果を選ぶと、偶然の好成績を実力と取り違えます。

1. 設定を選ぶ期間と、確かめる期間を分ける
2. 何通り試したかを数える
3. 結果が良くても、模擬実行で確かめるまで信用しない

考え方は[バックテストの考え方](backtest-concepts.md)に、rbot に手伝わせる方法は[実行記録と Study](run-records.md)にあります。

---

次へ: [模擬実行で確かめる](06-dry-run.md)
