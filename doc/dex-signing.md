# DEX 向けの共通部品

DEX アダプターが使う署名、ナンス、価格の丸めの部品。方針は「Hyperliquid の perps から始め、次に Aster」。

## 鍵の置き場所

既存の環境変数をそのまま使う。

| 変数 | 中身 |
|---|---|
| `HYPERLIQUID_API_KEY` | 本体口座（またはサブアカウント）のアドレス。照会に使う |
| `HYPERLIQUID_API_SECRET` | 本体口座が承認した API ウォレットの秘密鍵。署名だけに使う |

本体口座の秘密鍵は渡さない。API ウォレットは出金できない。ナンスは署名者ごとに管理されるので、プロセスごとに別の API ウォレットを使う。

## `rbot_wallet` クレート

- `EvmWallet`: secp256k1 の秘密鍵、アドレス導出、EIP-712 署名。`Debug` とエラーに鍵を出さない。
- `NonceCounter`: ミリ秒時刻を下限に単調増加するナンス。同じミリ秒でも重複しない。
- `hyperliquid`: L1 アクション（`order`, `cancel`, `cancelByCloid`, `scheduleCancel`, `updateLeverage`）の msgpack ハッシュと署名、`/exchange` の送信本体。`cloid_for` は rbot の顧客注文 ID を 16 バイトの cloid に決定的に変換するので、再起動後も対応を復元できる。

署名は公式 `hyperliquid-python-sdk` の出力と一致することを固定値で確認している。

```sh
cargo test -p rbot_wallet
```

固定値は `modules/rbot_wallet/tests/data/` にある。SDK 側の署名仕様が変わったら、同じ場所の生成スクリプトを SDK を入れた環境で `python -I gen_hyperliquid_vectors.py > hyperliquid_l1_vectors.json` として作り直す。鍵はテスト専用の公開値。

## 有効数字での価格制限

`MarketConfig.price_sig_figs` を設定すると、指値は `price_unit` の倍数であることに加えて、有効数字がこの桁数以内でなければならない。整数の価格は桁数によらず有効。Hyperliquid は 5 桁、`price_unit` は perps で `10^-(6 - szDecimals)`、spot で `10^-(8 - szDecimals)`。

`round_price` は両方の条件を満たすように切り捨てる。未設定（`None`）なら従来どおり `price_unit` だけで判定する。銘柄一覧の `price_sig_figs` から読み込まれる。

## 機能宣言

`positions`, `funding`, `leverage`, `schedule_cancel` を追加した。既存 3 社はすべて非対応と宣言する。
