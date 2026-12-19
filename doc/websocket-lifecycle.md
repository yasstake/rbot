# WebSocket の接続確認と再接続

Bybit、Binance、Bitbank では、公開配信と口座配信を別々に管理します。
通常の `Runner.real_run()` は両方を開始し、購読を確認してから Session を作ります。
`Runner.dry_run()` は公開配信だけを開始します。BackTest はどちらにも接続しません。

## 接続状態を確認する

```python
print(market.market_stream_ready)
print(exchange.user_stream_ready)
```

これらのプロパティの参照自体では通信しません。
手動で Real の Session を作る場合は、先に `market.open_market_stream()` と
`exchange.open_user_stream()` を呼びます。この2メソッドはネットワークに接続します。
認証情報が空の場合は口座配信の接続前にエラーになります。

| 取引所 | 公開配信の確認 | 口座配信の確認 |
|---|---|---|
| Binance | SUBSCRIBE の ID が一致し、result が null | [WebSocket API](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#user-data-stream-subscribe-signature) の userDataStream.subscribe.signature が成功し、subscriptionId を取得 |
| Bybit | [subscribe の成功と req_id](https://bybit-exchange.github.io/docs/v5/ws/connect) の一致 | auth 成功後に order と wallet をまとめて購読し、成功と req_id を確認 |
| Bitbank | [Socket.IO](https://github.com/bitbankinc/bitbank-api-docs/blob/master/public-stream_JP.md) で板差分と約定の各部屋から最初のイベントを受信 | [PubNub](https://github.com/bitbankinc/bitbank-api-docs/blob/master/private-stream_JP.md) の Connected または Reconnected を確認 |

## 障害時の挙動

- 初回接続と各再接続は、認証・購読を含めて1配信あたり最大30秒です。初回の失敗は呼び出し元に返します。Bitbank は約定の少ない銘柄では時間切れになることがあります。
- 購読確認前に受信したイベントは最大4,096件まで保持し、確認後に順番に処理します。上限を越えた場合は接続に失敗します。
- WebSocket は Ping/Pong を含む受信が65秒途絶えると切断扱いになります。Bitbank の口座配信には PubNub の接続状態を使います。
- 切断を検知すると ready が false になり、1秒から最大30秒まで待ち時間を倍増させて再接続します。認証と購読を再確認してから ready に戻ります。
- Real の Session は指値・成行の新規注文前にも両方の状態を検査します。切断中も取消と状態照合は試行できます。取引所オブジェクトを直接呼ぶ REST 注文はこの Session の検査対象外です。
- 再接続中に欠落した注文通知の自動復元や板の欠番修復は行いません。未確認注文の扱いは[注文状態管理](order-lifecycle.md)を参照してください。

## 口座通知と UDP

注文・残高通知は取引所インスタンスごとの専用経路で Real セッションへ送ります。
公開の配信ハブや UDP プロキシには転送しません。注文は市場ごとに絞り込み、Session が注文 ID を照合します。
`real_run(client=True)` でもローカルの両配信の確認が必要です。公開データは UDP から受け取り、口座通知はローカルで受け取ります。
独自の取引所・市場を使う場合も Real では両方の ready プロパティが必要です。

Binance の接続先を埋め込み JSON でも更新したため、銘柄データのバージョンは変わります。実行時に JSON をダウンロードする処理はありません。
