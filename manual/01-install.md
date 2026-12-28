# 1. インストールする

[目次](README.md) ｜ 次へ: [約定データを取得する](02-download-data.md)

Python から `import rbot` できる環境を作ります。

## 必要なもの

| 項目 | 条件 |
|---|---|
| OS | macOS（Apple Silicon）、Linux（x86_64）、Windows（x64） |
| Python | 3.9 以上。3.12 を推奨。AI 連携（MCP）を使うなら 3.10 以上 |

これ以外の環境（Intel Mac など）では、インストール時にソースからビルドします。[Rust](https://www.rust-lang.org/tools/install) 1.95 以上が必要です。

## 手順

### 1-1. 作業フォルダーを作る

```sh
mkdir my-rbot
cd my-rbot
```

### 1-2. 仮想環境を作って有効にする

macOS と Linux:

```sh
python3 -m venv .venv
. .venv/bin/activate
```

Windows の PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

PowerShell で「スクリプトの実行が無効になっている」というエラーが出たら、そのウィンドウだけで実行を許可してから、もう一度有効にします。

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.venv\Scripts\Activate.ps1
```

設定を変えたくなければ、有効にせず、以後の `python` を `.venv\Scripts\python.exe` に、`rbot-ai` を `.venv\Scripts\rbot-ai.exe` に読み替えます。どちらの方法でも、rbot はこの仮想環境に入ります。

ターミナルを開き直したら、2行目の「有効にする」だけをもう一度実行します。

### 1-3. rbot を入れる

```sh
python -m pip install "rbot>=0.6.0"
```

Polars などの必要なライブラリも一緒に入ります。

### 1-4. 動作を確かめる

次の内容を `check.py` に保存します。

```python
import rbot

print(rbot.__version__)
print(rbot.MarketCatalog.symbols("bitbank", "spot")[:5])
print(rbot.get_data_root())
```

```sh
python check.py
```

版の番号、Bitbank の銘柄名、データの保存場所が表示されれば成功です。この確認では通信しません。英語の免責表示も出ますが、エラーではありません。

## ほかの入れ方

**AI アプリから使うだけの場合**: Python のプログラムを書かないなら、[uv](https://docs.astral.sh/uv/getting-started/installation/) で `rbot-ai` コマンドだけを入れられます。続きは [AI / MCP 連携](ai-mcp.md) を見てください。

```sh
uv tool install --python 3.12 "rbot>=0.6.0"
```

この方法では専用の環境に入るので、普段の Python からは `import rbot` できません。

**開発中の版を使う場合**: Rust 1.95 以上を用意し、リポジトリのルートで `python -m pip install .` を実行します。

**0.3 系から更新する場合**: 約定データの取り直しと Agent の修正が必要です。先に[変更点](changes.md)を確認してください。

---

次へ: [約定データを取得する](02-download-data.md)
