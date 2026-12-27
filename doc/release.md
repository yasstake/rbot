# rbot の Python パッケージ公開手順

MCP SDK は標準の依存関係で、Python 3.10 以上なら `pip install rbot` だけで入る。Python 3.9 では入らず、`rbot-ai serve` は対応バージョンを示して終了する。以前の指定方法 `rbot[ai]` も使えるが、入るものは同じ。

## まず公開せずに確認する

GitHub Actions の **Build and publish Python distributions** で **Run workflow** を選ぶ。手動実行ではタグを選んでもアップロード先は Actions の成果物だけ。main への通常の push でも PyPI には公開されない。

| ワークフロー | 起動 | 公開先 |
|---|---|---|
| [release_build.yml](../.github/workflows/release_build.yml) | リリースタグ | GitHub Release と TestPyPI |
| 同上 | 手動 | なし（ビルドと検査だけ） |
| [publish_pypi.yml](../.github/workflows/publish_pypi.yml) | 手動だけ | PyPI |

[release_build.yml](../.github/workflows/release_build.yml) は Linux x86_64、Windows x64、macOS Apple Silicon の wheel をソース配布物から作る。CPython 3.9 以降の通常の GIL 付き ABI を対象にし、インストール試験は CPython 3.12 で実施する。ソース配布物は Linux ビルド分を使う。

1. 各 OS でビルドし、部品表のローカルパスと連絡先を除去して wheel の RECORD を再作成する。
2. 作成済み wheel を別々の空の仮想環境に`rbot` と `rbot[ai]` でインストールし、依存関係、バージョン、MCP SDK の有無、CLI のヘルプを確認する。オフラインテストと MCP の接続試験は `rbot` の環境だけで行う。
3. 3種類の wheel とソース配布物のファイル構成・バージョン・プラットフォームを照合し、Twine と Gitleaks を実行する。検査後の成果物は `verified-distributions`。
4. タグ push の場合だけ、検査済み成果物を再ビルドせず公開する。`github-release` ジョブは同名の GitHub Release を作成して wheel とソース配布物を添付する（a・b・rc は prerelease 扱い）。TestPyPI の設定や成否には依存しない。README、`manual/01-install.md`、`manual/ai-mcp.md`、`doc/pypi.md` の導入手順にはバージョンを書いているため、新しい版では更新する。`manual/README.md` の「対象の版」と `manual/changes.md` も更新する。

## 公開前の一度だけの設定

**publish_pypi.yml を使う前に GitHub の pypi Environment を作り、Required reviewers を設定する。** YAML の environment 指定だけでは承認待ちにならない。公開元を制限するため、デプロイ元は testpypi をリリースタグ、pypi を main ブランチに限定し、タグ作成権限も制限する。

PyPI と TestPyPI は別々に設定する。各サービスで rbot の所有・管理権限を確認し、プロジェクトの Publishing 画面から GitHub を登録する。プロジェクト未作成の場合はアカウントの Publishing で Pending Publisher を設定する。

| 項目 | TestPyPI | PyPI |
|---|---|---|
| GitHub owner | yasstake | yasstake |
| Repository | rbot | rbot |
| Workflow filename | release_build.yml | publish_pypi.yml |
| Environment | testpypi | pypi |

以前 PyPI に release_build.yml を登録していた場合は、publish_pypi.yml を登録してから削除する。

PyPI 系の公開ジョブだけが `id-token: write` を持つ。GitHub Release を作成・更新するジョブは `contents: write` のみ。長期 API トークンの登録は不要。[PyPI の登録手順](https://docs.pypi.org/trusted-publishers/adding-a-publisher/) と [GitHub Actions での配布方法](https://packaging.python.org/en/latest/guides/publishing-package-distribution-releases-using-github-actions-ci-cd-workflows/) を参照。

## バージョンと公開先

ルートの Cargo.toml の package.version を変更し、`cargo metadata --format-version 1` で Cargo.lock を更新する。差分を確認し、両方を main に反映する。Python のバージョンは maturin が Cargo から取得する。タグの表記は `python scripts/check-release.py` の出力に v を付けたもの。

| Cargo | Git タグ | publish_pypi.yml での PyPI 公開 |
|---|---|---|
| 0.5.0-alpha.2 | v0.5.0a2 | 不可 |
| 0.5.0-beta.1 | v0.5.0b1 | 可 |
| 0.5.0-rc.1 | v0.5.0rc1 | 可 |
| 0.5.1 | v0.5.1 | 可 |

どのタグも GitHub Release と TestPyPI に公開する。タグだけでは PyPI に公開されない。

タグとバージョンの不一致や main に含まれないコミットは公開前に拒否する。通常のリリースは最新の main で手動ビルドとオフライン CI の成功を確認してから実施する。README、`manual/01-install.md`、`manual/ai-mcp.md`、`doc/pypi.md` の導入手順は公開する版（アルファ版は GitHub Release、ベータ版以降は PyPI）を指すので、main への反映後は間を空けずに公開する。次は **GitHub Release と TestPyPI に実際に公開する** 例。

```sh
git switch main
git pull --ff-only origin main
python scripts/check-release.py --tag v0.5.1
git tag -a v0.5.1 -m "rbot 0.5.1"
git push origin refs/tags/v0.5.1
```

TestPyPI には依存パッケージを探しに行かない。空の環境で対象 wheel だけを TestPyPI から取得し、通常の PyPI から依存を解決する。

```sh
python -m pip download --index-url https://test.pypi.org/simple/ --no-deps --only-binary=:all: --dest preview rbot==0.5.1
python scripts/test-release.py preview
```

公開済みのファイルは再利用せず、修正は新しい番号で出す。

## PyPI に公開する

ベータ版以降を TestPyPI で確認した後、GitHub Actions の **Publish to PyPI** を main から実行し、version に v を付けない版（例: 0.5.1）を入力する。

1. main 以外からの実行、アルファ版、タグがない版、main に含まれないタグを拒否する。
2. TestPyPI のファイルをダウンロードし、GitHub Release と名前と SHA-256 が全て一致することを `scripts/fetch-release.py` で確かめる。再ビルドはしない。TestPyPI への公開が失敗した版は公開できない。
3. pypi Environment の承認後に PyPI へ公開し、GitHub Release の説明に PyPI からの導入方法を加える。

公開ジョブだけが失敗した場合は、同一実行で失敗したジョブのみ再実行する。

## 手元での配布テスト

Python 3.12 と Rust がある macOS / Linux で、空の出力先を使用する例。用意したビルド環境で実行する。

```sh
python -m pip install 'maturin==1.16.0' 'wheel>=0.46,<1' 'twine>=6,<7' packaging
export TMPDIR=/tmp
export RUSTFLAGS="--remap-path-prefix=$HOME=/build"
maturin build --locked --release --sdist -i python -o dist
python scripts/prepare-wheel.py dist
python scripts/check-release.py --dist dist --scan-dir target/release-scan
python -m twine check --strict dist/*
gitleaks dir target/release-scan --config .gitleaks.toml --redact --ignore-gitleaks-allow
python scripts/test-release.py dist
```
