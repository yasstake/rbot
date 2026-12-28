# rbot マニュアル

rbot を使う人のための説明書です。Python の基本（関数、クラス、ライブラリの導入）を知っていれば、rbot が初めてでも「はじめに」を上から順に進めるだけで動かせます。

rbot そのものを開発する人向けの文書は [doc/](../doc/) にあります。

## はじめに

1ページが1ステップです。5 までは API キーも口座も要らず、注文も出ません。

1. [インストールする](01-install.md)
2. [約定データを取得する](02-download-data.md)
3. [最初の Agent を書く](03-first-agent.md)
4. [バックテストを実行する](04-first-backtest.md)
5. [結果を読む](05-read-results.md)
6. [模擬実行で確かめる](06-dry-run.md)
7. [実取引を始める前に](07-real-run.md)（実際のお金が動きます）

## 項目別の説明

| 知りたいこと | ページ |
|---|---|
| 約定モデル、手数料、遅延、過剰最適化、期間の分け方 | [バックテストの考え方](backtest-concepts.md) |
| 設定を試した回数の記録、Study による改良 | [実行記録と Study](run-records.md) |
| 複数の取引所や銘柄を同時に使う | [複数市場のバックテスト](multi-market-backtest.md)、[複数市場の模擬実行](multi-market-dry-run.md) |
| 市場データの受信とボットを別のプロセスに分け、ボットだけを入れ替える | [配信モード](streaming-mode.md) |
| 約定データの取得、保存場所、検査と修復 | [データの取得と保存](data.md) |
| 板を短時間だけ採取し、厚みや成行の費用を調べる | [板を採取する](board-capture.md) |
| 取引所ごとの対応状況、銘柄名、価格と数量の刻み | [取引所と銘柄](markets.md) |
| Hyperliquid の使い方 | [Hyperliquid](hyperliquid.md) |
| API キー、環境変数 | [API キーと環境設定](configuration.md) |
| 実注文の状態、再起動、手動での復旧 | [実注文の管理と復旧](real-orders.md) |
| AI アプリから約定データを調べる | [AI / MCP 連携](ai-mcp.md) |
| エラーや思わぬ動作 | [困ったときは](troubleshooting.md) |
| 版ごとの違い、更新時の注意 | [変更点](changes.md) |

## API マニュアル

クラスとメソッドの一覧は [API マニュアル](api/README.md) にあります。

## 対象の版

このマニュアルは開発中の版に合わせています。次の機能は 0.5.1 にはまだありません。

- 実行記録（`session.run_info`、`rbot.runs`）と `Study`
- 引数 `evaluate_from`、`record`、`note`
- `back_test_multi` と `dry_run_multi` の `log_file`
- 引数 `market_order_price_slip`（0.5.1 ではカタログの値に固定）
- `market.download()` の戻り値（0.5.1 では `None`）
- 配信が切れていた間の約定の[取り直し](data.md#配信が切れていた間の約定)と `market.stream_gaps()`
- 同じ `log_file` を使ったときに前のログを残す動作（0.5.1 では消えます）
- [配信モード](streaming-mode.md)（`start_proxy` と `client=True`。0.5.1 では約定が届きません）
- `RBOT_PUBLIC_ONLY` による[実注文の禁止](configuration.md#実注文を禁止する)（0.5.1 では API キーを読まないだけです）
- [板の採取](board-capture.md)と分析（`rbot-ai capture_board`、`analyze_board`）

「はじめに」のコードは、これらを使わずに動くように書いています。入っている版は `python -c "import rbot; print(rbot.__version__)"` で分かりますが、開発中の版も同じ `0.5.1` と表示することがあります。`python -c "import rbot; print(hasattr(rbot, 'Study'))"` が `True` なら、上の機能を使えます。
