# 銘柄情報の更新

Rust は `modules/rbot_lib/src/common/exchange.json` を `include_str!` でビルド時に埋め込みます。
銘柄情報の読み込み、一覧取得、バージョン確認はオフラインで完結します。
GitHub への公開、ダウンロード、起動時の更新は行いません。
稼働中のプロセスには更新が反映されません。

利用者向けの照会方法と注文の事前検査は[取引所と銘柄](../manual/markets.md)にあります。

## 開発時の再生成

リポジトリのルートで、開発用 Python 環境に `scripts/catalog/requirements.txt` の CCXT を用意します。
保存済み応答を使う場合は、同じディレクトリに `api-binance.json`、`api-bitbank.json`、
`api-bybit_spot.json`、`api-bybit_linear.json` を置きます。
それぞれ exchangeInfo、spot/pairs、instruments-info の完全な公開応答を使います。
取得日時をタイムゾーン付きで指定します。

```sh
python scripts/catalog/generate.py --responses target --as-of 2026-12-18T22:57:37+00:00
python -m unittest discover -s scripts/catalog
cargo test --frozen -p rbot_lib --lib common::ccxt_config
git diff --stat
```

取引所への通信を許可する開発環境でのみ、次のコマンドをローカルの定期ジョブから実行できます。
24時間以上経過した取引所だけを CCXT で取得します。定期ジョブの登録は行っていません。

```sh
python scripts/catalog/generate.py --live --if-older-than-hours 24
```

`--exchange bitbank` などで対象を限定できます。重複や価格・数量刻みの不正、商品区分ごとの有効銘柄の全消失または20%を超える減少を検出すると、書き換え前に停止します。
差分を確認後、`maturin build --frozen` で再ビルドし、新しい wheel をインストールしてプロセスを再起動してください。

## 更新前に差分を確認する

`--preview` は通常の更新と同じ検証を行い、銘柄ファイルを書き換えずに JSON を標準出力へ返す。件数などのログは標準エラーへ出る。`--output` とは併用できない。保存済み応答の取得時刻を指定する例を示す。

```sh
python scripts/catalog/generate.py --responses target --as-of 2026-12-18T22:57:37+00:00 --preview > target/catalog-diff.json
```

終了コードが 0 のときだけレポートを使用する。取引所ごとに更新前と候補の取得時刻・CCXT 版、および `changes` を返す。商品区分と取引所固有 ID で対応付け、銘柄名は CCXT 形式で表示する。

| event | 意味 |
|---|---|
| listed / new_inactive | 新たに見つかった有効銘柄 / 無効銘柄 |
| inactive / reactivated | 取引停止などで無効化 / 再有効化 |
| missing | 前回有効だった銘柄が応答にない。廃止か一時的な欠落かは要確認 |
| renamed | 同じ商品区分・ID で CCXT 名が変更された |
| conditions | 価格・数量刻み、最低数量・金額、手数料、契約単位、通貨の変更前後 |

同一銘柄に複数の変更があれば個別に記録する。過去に無効化済みの銘柄の欠落は繰り返し報告しない。
定期ジョブで前述の `--live --if-older-than-hours 24` に `--preview` を付けると、更新対象がない場合は空のオブジェクトを返す。プレビューでは取得日時も更新しないため、期限を過ぎたまま再実行すれば再度通信する。実際の更新時に再取得すると結果が変わり得る。同じ内容を反映するには確認した保存済み応答と同じ取得時刻、CCXT 版を使う。
