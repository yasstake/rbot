# Real セッションの注文状態管理

Bybit・Binance・Bitbank の実注文は Session で追跡します。BackTest と Dry の注文シミュレーションは別処理です。
取引所オブジェクトの発注メソッドを直接呼ぶ場合、Session の再送防止は適用されません。

## 受付と確定

| 状態 | Session の扱い |
|---|---|
| PendingNew | 発注受付。確認できるまで未約定一覧には載せず、同一条件の再送を止めます。 |
| New / PartiallyFilled | 有効な注文として残数量を管理します。 |
| PendingCancel | 取消受付。注文を一覧に残し、追加の取消送信を止めます。 |
| Filled / Canceled / Rejected | 一覧から除外し、重複通知や遅れて届いた New による復活を防ぎます。 |

Bybit の[発注](https://bybit-exchange.github.io/docs/v5/order/create-order)と[取消](https://bybit-exchange.github.io/docs/v5/order/cancel-order)は非同期です。受付後は注文通知または状態照会で確定します。取消待ちに約定した場合は約定を反映します。
`expire_order()` は、その呼び出しで取消確定を確認できた場合に true を返します。false には受付済みや結果不明も含まれます。

## タイムアウトと照合

送信後に応答を確認できない場合、利用可能な ID で状態を照会します。発注・取消の自動再送はしません。
照会で見つからない場合も結果不明として保持します。発注の重複判定は同じ Session 内の売買方向、注文種別、[事前検査](market-catalog.md#新規注文の事前検査)に通った価格と数量が対象です。

```python
print(session.pending_order_ids)   # 発注時のローカル ID
print(session.pending_cancel_ids)  # 取消対象の取引所注文 ID

# Real モードで注文権限がある場合のみ。未確認の注文があれば取引所に問い合わせます。
for order in session.reconcile_orders():
    print(order.order_id, order.status)
```

照会結果は Session に反映され、変化のあった注文が戻ります。照会自体はエージェントの on_update を呼びません。
個別照会には `exchange.get_order_status(config, id, by_client)` を使えます。取引所注文 ID は False、クライアント注文 ID は True を指定します。

- Bybit は [注文照会](https://bybit-exchange.github.io/docs/v5/order/open-order)、Binance は [Query order](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#query-order-user_data) を使用します。
- [Bitbank](https://github.com/bitbankinc/bitbank-api-docs/blob/master/rest-api_JP.md) は取引所注文 ID が必要です。発注応答が失われて ID が分からない場合、価格・数量から推測せず保留します。取引所側の注文履歴を確認してください。
- 保留情報はメモリ上にあり、プロセス再起動や別セッションには引き継がれません。結果不明のまま再起動して再発注すると重複する可能性があります。
- この処理は銘柄 JSON の更新やダウンロードを行いません。

## 残高と手数料

Bybit UNIFIED の[残高照会](https://bybit-exchange.github.io/docs/v5/account/wallet-balance)と[口座通知](https://bybit-exchange.github.io/docs/v5/websocket/private/wallet)には同じ計算を使います。
通貨別の `volume` は `walletBalance - spotBorrow`、`free` はそこから現物注文の `locked` を引いた値（下限ゼロ）です。`spotBorrow` がない旧形式では借入額をゼロとして扱います。
この値は現物保有分の目安です。デリバティブの必要証拠金や出金制限は反映しないため、発注可能額・出金可能額の判定には使えません。

Real では受信した手数料を `session.fees_by_currency` に通貨別に集計します。負の手数料は還元として扱います。
`session.total_profit` からは決済側の手数料と、約定価格で換算した基軸通貨の手数料を差し引きます。
たとえば BTC/USDT の BTC 手数料は USDT に換算します。MNT など第三通貨は換算せず、通貨別集計に残します。Dry と BackTest は設定料率を使います。

- Bybit の[注文照会](https://bybit-exchange.github.io/docs/v5/order/open-order)と[注文通知](https://bybit-exchange.github.io/docs/v5/websocket/private/order)では `cumFeeDetail` を優先します。空または未提供なら旧形式の `cumExecFee` を使います。`order.fee_detail` は取引所から直接取得した注文では累計、Session の更新イベントでは前回からの差分です。複数通貨を単一の `commission` に合算しません。
- Bitbank の[約定通知](https://github.com/bitbankinc/bitbank-api-docs/blob/master/private-stream_JP.md)は注文通知と別に届きます。追跡中または終了済みの自セッションの注文について、注文 ID と約定 ID ごとに一度だけ集計します。取消後の通知も反映します。手数料だけの通知ではポジションを増減せず、過去の注文ログも書き換えません。
- 集計はセッション内で受信した情報に限ります。切断中に失った Bitbank の約定通知は REST の注文照会だけでは復元できません。実口座残高は取引所の残高通知・照会結果を使い、手数料を再度差し引きません。
