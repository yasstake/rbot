# 実注文の管理と復旧

[目次](README.md)

> このページは `real_run` で実際の注文を出す人のためのものです。初めての人は、先に[実取引を始める前に](07-real-run.md)を読んでください。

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

## 接続状態を確認する

```python
print(market.market_stream_ready)
print(market.board_ready, market.board_update_id)
print(exchange.user_stream_ready)
```

これらを読むだけでは通信しません。`Runner.real_run()` は公開配信と口座配信の両方を開き、購読を確認してから始めます。切断中は新規注文を止めますが、取消と状態の照会は試せます。

### 切断中に約定したかもしれないとき

切断中に届かなかった注文通知は、自動では復元されません。**`reconcile_orders()` だけでは足りません。** この関数が問い合わせるのは、結果待ちや未確認の注文だけです。いったん `New` と確認された注文は対象外なので、切断中に約定していても気付けず、空の一覧が返ります。

1. Agent を止める。
2. 取引所の画面で、未約定の注文、注文履歴、約定履歴を確かめる。
3. 同じ設定（保存先、口座の別名、Agent のクラス名）で起動し直す。記録に残っている、終了を確認していない注文がすべて「未確認」になり、開始時に照合される。
4. `session.order_recovery` と `session.position` を、取引所の履歴と比べる。合わなければ取引を続けない。

起動し直しても、切断中に失った Bitbank の約定通知は復元できません。そこに含まれる手数料は `fees_by_currency` と `total_profit` に入らないので、取引所の約定履歴で確かめてください。

接続と再接続の内部の動作は、開発者向けの [WebSocket の接続確認と再接続](../doc/websocket-lifecycle.md)にあります。

## 再起動と保存先

Realでは送信前にSQLiteの書き込みを確定し、取引所の応答・注文通知・手数料を受け取るたびに状態を更新します。記録失敗時は送信しません。BackTestとDryはこのDBを使いません。

- 保存先はOSのrbotアプリデータ配下の `orders`。環境変数 `RBOT_ORDER_DIR` に絶対パスを設定して変更できます。市場データの `set_data_root` とは独立しています。ローカルの永続ディスクを使い、アクセス権を管理してください。
- 口座ごとに固定の別名を `RBOT_ORDER_ACCOUNT` で指定します。既定は `default`、英数字・ハイフン・下線の1〜64文字です。認証情報を別名に使わないでください。実際の口座との対応は利用者が管理します。
- `real_run` は1つの取引所につき1プロセスで動かします。同じ保存先・取引所・環境・口座別名では、通貨ペアが違ってもRealを1セッションに限定します。終了後も未処理の注文があれば元の市場とセッション名で復旧してください。RunnerではAgentクラス名、Sessionの直接生成で名前を省略した場合は `default` です。
- 再起動時は同じ設定を使用してください。保存先・別名・環境を変えると別の記録となり、重複防止は働きません。Bitbankの本番とテスト設定を同じ実口座で併用しないでください。別ホスト間の排他制御はありません。
- 復旧時は未約定一覧と注文IDを照合します。照合済みの建玉、平均価格、損益、通貨別手数料と重複判定用の履歴を引き継ぎます。終わった注文は1件ずつ別に保存し、消しません。同じ通知が後から届いても、約定数量と手数料を二重に数えません。注文ログは起動ごとに新しくなります。導入前の保留注文は復元できないので、初回起動前に取引所で確認してください。
- 0.5.1 までの版が作った記録は、最初の起動時に新しい形式へ自動で変わります。**変わった後は 0.5.1 までの版では開けません**（`unknown order journal version` というエラーになります）。戻す可能性があるなら、更新の前に注文をすべて終わらせ、rbot を止めて `orders` フォルダーを控えてください。戻したときは、控えた後の注文を取引所の履歴と照合してください。
- DBが破損した場合は同じ口座のバックアップを復元し、取引所の注文履歴と照合してください。DBやロックファイルを削除して注文制限を回避しないでください。

### 保留を確認する

```python
print(session.order_recovery)
updates = session.reconcile_orders()
print([(o.order_id, o.status) for o in updates])
print(session.order_recovery)
```

`pending` はIDと理由の組の一覧です。`submission_unknown` と `pending_new` は発注の結果待ち、`missing_exchange_id` は取引所ID不明、`pending_cancel` は取消結果待ち、`unverified_order` は復元後の照合待ちです。前の3種はローカルID、後の2種は取引所IDを示します。`last_checked_us` は保留分の一括照合が最後に完了した時刻（Unixマイクロ秒、未実施は None）です。個々の注文が確定したことを示す値ではありません。

`blocked` は復旧処理による新規発注停止を示します。通常の発注許可や接続状態の検査は別に適用されます。`journal_failed` が真なら記録に失敗しています。手動解除せず、ディスク・権限を確認し、保存済み状態から再起動してください。送信直後の書き込み失敗では取引所がすでに受け付けている可能性があります。

### 手動で照合する

取引所の注文・約定履歴を別途確認し、根拠を管理記録に残した場合だけ `session.resolve_pending_order(order_id, action, evidence, exchange_id=...)` を呼びます。結果不明のまま解除すると重複注文や計上漏れの原因になります。自動で呼び出さないでください。

| action | 確認事項と動作 |
|---|---|
| `not_accepted` | 取引所IDがなく、発注が受理されていないことを確認済み。ローカルIDを指定して保留を解除 |
| `link` | Bitbankなどの顧客指定ID非対応時に、ローカルIDと確認済みの取引所ID（`exchange_id`）を指定。IDで照会し、市場・方向・注文種別・数量・指値が一致する場合だけ対応付ける |
| `cancel_failed` | 取消が不成立と確認済み。取引所IDで取消保留を解除し、再照合までは新規注文を停止 |
| `closed_no_new_fills` | 取消待ちまたは未確認の注文が終了し、未計上の約定がないことを確認済み。取引所IDで一覧から外す。約定や手数料は作成しない |

`evidence` は `case-123` 形式の管理番号（数字1〜18桁）です。SQLiteの `history` 表に時刻、操作、ID、管理番号を保存します。認証情報や照会応答の本文は入力しないでください。これらの手動操作は取引所への発注や取消を行いません。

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
