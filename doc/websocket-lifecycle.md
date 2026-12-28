# WebSocket の接続確認と再接続

Bybit、Binance、Bitbank では、公開配信と口座配信を別々に管理します。
通常の `Runner.real_run()` は両方を開始し、購読を確認してから Session を作ります。
`Runner.dry_run()` は公開配信だけを開始します。BackTest はどちらにも接続しません。

## 接続状態を確認する

状態は `market.market_stream_ready`、`market.board_ready`、`market.board_update_id`、`exchange.user_stream_ready` で分かります。参照自体では通信しません。
手動で Real の Session を作る場合は、先に `market.open_market_stream()` と
`exchange.open_user_stream()` を呼びます。この2メソッドはネットワークに接続します。
認証情報が空の場合は口座配信の接続前にエラーになります。

| 取引所 | 公開配信の確認 | 口座配信の確認 |
|---|---|---|
| Binance | SUBSCRIBE の ID が一致し、result が null | [WebSocket API](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#user-data-stream-subscribe-signature) の userDataStream.subscribe.signature が成功し、subscriptionId を取得 |
| Bybit | [subscribe の成功と req_id](https://bybit-exchange.github.io/docs/v5/ws/connect) の一致 | auth 成功後に order と wallet をまとめて購読し、成功と req_id を確認 |
| Bitbank | [Socket.IO](https://github.com/bitbankinc/bitbank-api-docs/blob/master/public-stream_JP.md) で板差分・板全量・約定の各部屋に参加し、板全量の最初のイベントを受信。参加の応答はなく、約定と板差分は静かなペアで何分も届かないため待たない | [PubNub](https://github.com/bitbankinc/bitbank-api-docs/blob/master/private-stream_JP.md) の Connected または Reconnected を確認 |

## 板の同期

公開配信は板の初期同期が完了してから利用できます。`market.board_ready` は同期済みの公開配信が利用できるかを示します。`market.board_update_id` は適用済みの最終更新 ID で、未同期時は `None` です。接続開始後は配信側が板を管理し、同期中の板参照はエラーになります。

- [Binance](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly) は WebSocket の差分を保持しながら REST の板を取得します。最初の開始 ID より古い板は最大3回まで取得を試みます。適用済みの差分は捨て、次の開始 ID が最終 ID + 1 を超えた場合は板を無効化します。
- [Bybit](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook) は WebSocket の全量データで板を置き換えます。更新 ID が 1 に戻った場合も同様です。
- [Bitbank](https://github.com/bitbankinc/bitbank-api-docs/blob/master/public-stream_JP.md#板情報の処理方法) は `depth_whole` を受け取るたびに、前回より新しい全量データに置き換え、その `sequenceId` より新しい `depth_diff` を再適用します。

Bybit と Bitbank は ID の飛びだけで欠落を判定できません。古い差分や重複は無視します。片側が空、最良買値が最良売値以上、差分の保持上限（4,096件）超過などの場合は板を無効化します。板寄せ中も同じ判定を使います。

## 障害時の挙動

- 初回接続と各再接続は、認証・購読を含めて1配信あたり最大30秒です。初回の失敗は呼び出し元に返します。Bitbank は約定の少ない銘柄では時間切れになることがあります。
- 購読確認前に受信したイベントは最大4,096件まで保持し、確認後に順番に処理します。上限を越えた場合は接続に失敗します。
- WebSocket は Ping/Pong を含む受信が65秒途絶えると切断扱いになります。Bitbank の口座配信には PubNub の接続状態を使います。
- 切断を検知すると ready が false になり、1秒から最大30秒まで待ち時間を倍増させて再接続します。認証と購読を再確認し、公開配信では板を再構築してから ready に戻ります。
- 切断中に抜けた約定は、再接続の後に別のタスクが取り直して DB に入れます。[仕組み](#切断中の約定を埋める)
- Real の Session は指値・成行の新規注文前にも両方の状態を検査します。切断中も取消と状態照合は試行できます。取引所オブジェクトを直接呼ぶ REST 注文はこの Session の検査対象外です。
- 公開配信は、購読ごとに上限のない待ち行列で渡します。約定が急に増えたり Agent の処理が遅れたりしても、プロセス内で約定を失いません。
- `dry_run` と `real_run` は、約定の有無にかかわらず約1秒ごとに配信の状態と Ctrl-C を確認します。再接続中（`market_stream_ready` が false、`market_stream_alive` が true）は復旧を待ちます。配信の処理そのものが終わり、再接続しない場合（`market_stream_alive` が false）は `stream ended and will not reconnect` で停止します。Real では口座配信（`user_stream_alive`）も確認します。
- 約定が届かなくても、`execute_time` を過ぎれば終了します。
- `dry_run_multi` は約0.2秒ごとに確認し、切断中の市場への新規注文を拒否します。[複数市場のフォワードテスト](../manual/multi-market-dry-run.md)を参照してください。
- `client=True` の実行は、別プロセスの配信元を合図で監視します。配信元か、その市場の受信が終わると、`proxy_timeout` 秒後（既定10秒）にエラーで終わります。`0` なら警告だけで待ち続けます。まだ一度も受け取っていないものは待ちます。接続が続いたままデータだけが来ない状態は検知できません。[仕組み](#口座通知と-udp)
- 再接続中に欠落した注文通知の自動復元は行いません。未確認注文の扱いは[注文状態管理](../manual/real-orders.md)を参照してください。

## 切断中の約定を埋める

`market_adapter!` は、公開配信と一緒に `StreamGaps` と `GapFiller`（`modules/rbot_market/src/gaps.rs`）を動かします。利用者向けの説明は[データの取得と保存](../manual/data.md#配信が切れていた間の約定)にあります。

- **空きの範囲**: 始まりは切断に気付いた時刻ではなく、最後に受け取った約定の時刻です。切断に気付くのは最大65秒遅れるためです。終わりは購読を確認し直した時刻で、それ以後の約定は配信で届きます。約定が一度も届かなかった接続では、その接続が始まった時刻から次の空きが始まります。
- **実約定**: 直近の約定（`RecentTrades`）を取り、最初の約定が空きの始まりより前なら終わりです。届かなければ、`TradesRange` のある取引所（Binance）はページをさかのぼります。ID が保存済みのものは書きません。
- **返事の末尾**: 最後の約定が再接続の時刻に届かない返事は、静かな市場か、古い返事かを区別できません。5秒後に取り直し、それでも届かなければ、返事の最後から再接続までも空きとみなして足で確かめます。静かだったなら足に残りがなく、何も増えません。足のない Binance では、空きを見つけてから60秒たつまで再試行し、それでも変わらなければ静かだったとみなします。
- **足**: `TradesRange` がなければ、残りの範囲を足で埋めます。最後の足が確定するまで待ち、足ごとに「足の出来高 − 実約定の出来高」を `LogStatus::Virtual` の約定にします。高値と安値は、実約定が届いていない場合だけ、始値と終値は、その前後に実約定がない場合だけ加えます。足ごとに、前に作った仮の約定を1つのトランザクションで置き換えるので、もう一度実行しても増えません。同じ分に別の空きの仮の約定があれば、それも作り直します。先に作った仮の約定は、同じ足の中の後の切断の分も含んでいて、後から取れた実約定と重なるためです。実約定があるのに足がない分は、足がまだ作られていないとみなして再試行します。
- **記録**: 市場の DB の `stream_gaps` 表に、見つけた時点で `missing` として書き、埋めたら書き換えます。途中でプロセスが終わっても残ります。
- **配らない**: 埋めた約定は `MARKET_HUB` に流しません。Agent に過去の約定が届き、模擬注文が約定するためです。保存した後に `TradeDataFrame::clear_cache` を呼び、実行中の `ohlcv` に読み直させます。`client=True` の別プロセスのキャッシュは消せません。
- **再試行**: 3、10、30、60、120秒の間隔で試します。すべて失敗すると画面に1回警告し、次の再接続で試し直します。配信を閉じると、このタスクも終わります。

## 口座通知と UDP

注文・残高通知は取引所インスタンスごとの専用経路で Real セッションへ送ります。
公開の配信ハブや UDP プロキシには転送しません。注文は市場ごとに絞り込み、Session が注文 ID を照合します。
`real_run(client=True)` でもローカルの両配信の確認が必要です。公開データは UDP マルチキャストから受け取り、口座通知はローカルで受け取ります。
独自の取引所・市場を使う場合も Real では両方の ready プロパティが必要です。

UDP の配信（`start_proxy` と `client=True`）は同じマシンの中だけで行います。ループバックを使うため LAN には流れず、ネットワークがなくても動きます。ほかのマシンから届いたデータは捨てます。宛先は `RBOT_MULTICAST_ADDR`（既定 224.0.0.51）と `RBOT_MULTICAST_PORT`（既定 3001）で変更できます。

板は UDP では送らず、`start_proxy` が別スレッドの HTTP サーバー（`127.0.0.1:8080` 固定、`BoardServer`）で配ります。ポートを確保してから約定の中継を始めるので、使用中なら何も中継せずにエラーになります。`start_proxy` は1秒ごとに Ctrl-C と板サーバーの状態を確かめ、終わるときに板サーバーも止めます。板サーバーが先に落ちても、`start_proxy` が終わるまでポートは空きません。

約定と板には、本番かテストネットかの印（`production`）と、配信元の番号（`source`、`start_proxy` の開始時刻）が付きます。受け取る側は次のように照合します。

- **環境が違う約定、印のない約定**: Agent に渡さず、エラーで終わります。印を付けない古い版の配信元も、このエラーになります。配信元と受け取る側は同じ版で動かしてください。
- **環境が違う板**: 使わずにエラーにします。ほかの市場の板を `select_board(config)` で読むときは、その市場の環境が分からないので確かめません。
- **配信元が替わった**: 環境が同じなら続け、画面に警告を出します。止まっていた間の約定は抜けます。番号は約定と一緒にキューに入り、板は Session に反映済みの最後の約定の番号と照合します。`on_clock` は約定を反映する前に呼ぶので、そこではまだ前の配信元の番号です。そのため、Agent が新しい配信元の最初の約定に進むまで、板の読み取りはエラーになります。受信済みでも、前の配信元の約定が残っている間は同じです。

`start_proxy` は毎秒、市場名のない合図（`BroadcastMessage::beat`）を送り、終わる直前に「終了」の合図を送ります。受信スレッド（`UdpReceiver::open_channel`）は、合図が途切れた秒数を `ProxyStatus` に書きます。合図はキューに入れません。Agent の処理が遅れると、キューには止まった配信元の古い約定が残るため、取り出した約定を生存の証拠にしてはいけません。`ProxyWatch`（`runner/proxy_watch.rs`）は、キューの残りに関係なく約1秒ごとに `ProxyStatus` を見て、警告し、終わらせます。1周で最大1秒しか数えないのは、PC のスリープから戻った直後に誤って終わらせないためです。約定も合図とみなします。最後の合図はポートを放す前に送るので、次の配信元の合図より後には届きません。

市場ごとの受信の状態は `FeedState`（接続中、再接続中、終了）です。`market_adapter!` が配信を開くときに `ManagedStream::probe` を `MARKET_HUB.add_feed` に登録し、`start_proxy` が毎秒 `MARKET_HUB.feeds()` を読んで、市場ごとの合図（`BroadcastMessage::feed_beat`）を送ります。登録は市場オブジェクトが破棄されても残り、「終了」になります。同じ市場に複数の配信があれば、一番良い状態を使います。`ManagedStream` は無期限に接続し直すので、「再接続中」では実行を終わらせません。「終了」は生存の合図とみなさず、`proxy_timeout` 秒で終わらせます。接続が続いたままデータだけが来ない状態は、これでは分かりません。

Binance の接続先を埋め込み JSON でも更新したため、銘柄データのバージョンは変わります。実行時に JSON をダウンロードする処理はありません。
