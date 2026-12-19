# Real セッションの注文状態管理

Bybit・Binance・Bitbank の実注文は Session で追跡します。BackTest と Dry の注文シミュレーションは別処理です。
取引所オブジェクトの発注メソッドを直接呼ぶ場合、Session の再送防止は適用されません。

## 受付と確定

| 状態 | Session の扱い |
|---|---|
| PendingNew | 発注受付。確認できるまで未約定一覧には載せず、新規発注を止めます。 |
| New / PartiallyFilled | 有効な注文として残数量を管理します。 |
| PendingCancel | 取消受付。注文を一覧に残し、追加の取消送信を止めます。 |
| Filled / Canceled / Rejected | 一覧から除外し、重複通知や遅れて届いた New による復活を防ぎます。 |

Bybit の[発注](https://bybit-exchange.github.io/docs/v5/order/create-order)と[取消](https://bybit-exchange.github.io/docs/v5/order/cancel-order)は非同期です。受付後は注文通知または状態照会で確定します。取消待ちに約定した場合は約定を反映します。
`expire_order()` は、その呼び出しで取消確定を確認できた場合に true を返します。false には受付済みや結果不明も含まれます。

## タイムアウトと照合

送信後に応答を確認できない場合、利用可能な ID で状態を照会します。発注・取消の自動再送はしません。
照会で見つからない場合も結果不明として保持します。発注・取消の結果不明や復旧時の未確認注文が残る間は、異なる条件の新規発注も止めます。既存注文の照会と、許可済みの取消は可能です。

```python
print(session.pending_order_ids)   # 発注時のローカル ID
print(session.pending_cancel_ids)  # 取消対象の取引所注文 ID

# Real モード専用。照会には取引所の読み取り権限が必要です。未確認の注文があれば取引所に問い合わせます。
for order in session.reconcile_orders():
    print(order.order_id, order.status)
```

照会結果は Session に反映され、変化のあった注文が戻ります。照会自体はエージェントの on_update を呼びません。
個別照会には `exchange.get_order_status(config, id, by_client)` を使えます。取引所注文 ID は False、クライアント注文 ID は True を指定します。

- Bybit は [注文照会](https://bybit-exchange.github.io/docs/v5/order/open-order)、Binance は [Query order](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#query-order-user_data) を使用します。
- [Bitbank](https://github.com/bitbankinc/bitbank-api-docs/blob/master/rest-api_JP.md) は取引所注文 ID が必要です。発注応答が失われて ID が分からない場合、価格・数量から推測せず保留します。取引所側の注文履歴を確認してください。

- この処理は銘柄 JSON の更新やダウンロードを行いません。

## 再起動と保存先

Realでは送信前にSQLiteの書き込みを確定し、取引所の応答・注文通知・手数料を受け取るたびに状態を更新します。記録失敗時は送信しません。BackTestとDryはこのDBを使いません。

- 保存先はOSのrbotアプリデータ配下の `orders`。環境変数 `RBOT_ORDER_DIR` に絶対パスを設定して変更できます。市場データの `set_data_root` とは独立しています。ローカルの永続ディスクを使い、アクセス権を管理してください。
- 口座ごとに固定の別名を `RBOT_ORDER_ACCOUNT` で指定します。既定は `default`、英数字・ハイフン・下線の1〜64文字です。認証情報を別名に使わないでください。実際の口座との対応は利用者が管理します。
- 同じ保存先・取引所・環境・口座別名ではRealを1セッションに限定します。終了後も未処理の注文があれば元の市場とセッション名で復旧してください。RunnerではAgentクラス名、Sessionの直接生成で名前を省略した場合は `default` です。
- 再起動時は同じ設定を使用してください。保存先・別名・環境を変えると別の記録となり、重複防止は働きません。Bitbankの本番とテスト設定を同じ実口座で併用しないでください。別ホスト間の排他制御はありません。
- 復旧時は未約定一覧と注文IDを照合します。照合済みの建玉、平均価格、損益、通貨別手数料と重複判定用の履歴を引き継ぎます。注文ログは起動ごとに新しくなります。導入前の保留注文は復元できないので、初回起動前に取引所で確認してください。
- DBが破損した場合は同じ口座のバックアップを復元し、取引所の注文履歴と照合してください。DBやロックファイルを削除して注文制限を回避しないでください。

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
