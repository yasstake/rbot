# rbot

Research crypto markets and replay individual trades with a Rust engine and a Python API.
The package includes adapters for Binance, Bybit and Bitbank.

## Install

For the `rbot-ai` command and the MCP server, use [uv](https://docs.astral.sh/uv/getting-started/installation/).
It creates the environment and provides Python 3.12 when needed:

```sh
uv tool install --python 3.12 "rbot>=0.6.0"
rbot-ai mcp_config   # print setup for Claude, ChatGPT and Codex
```

To import rbot from Python, install it in a virtual environment. Python 3.12 is recommended:

```sh
python -m pip install "rbot>=0.6.0"
```

Upgrading from 0.3 needs a fresh download of stored trades and changes to agents. See the
[release notes](https://github.com/yasstake/rbot#readme).
rbot needs Python 3.9 or later. The MCP server needs Python 3.10 or later, and its libraries are installed with the package.
Prebuilt wheels cover macOS (Apple Silicon), Linux x86_64 and Windows x64.
When a compatible wheel is unavailable, a source build requires a Rust 1.95+ toolchain
and platform build tools.

## Inspect markets offline

```python
import rbot

print(rbot.__version__)
print(rbot.MarketCatalog.status("binance"))
print(rbot.MarketCatalog.symbols("bitbank", "spot")[:5])
```

## Tick research with MCP

```sh
rbot-ai list_markets '{"exchange":"binance","symbol":"BTC/USDT"}'
rbot-ai serve
```

The local stdio server reads previously indexed archives. Use the CLI to download
public data separately. Query individual trades, time bars, tick bars, volume
bars and trade context. Strategy replay is opt-in. MCP provides no live order tools.

- [Manual (Japanese)](https://github.com/yasstake/rbot/blob/main/manual/README.md)
- [MCP setup and data preparation](https://github.com/yasstake/rbot/blob/main/manual/ai-mcp.md)
- [Market catalog](https://github.com/yasstake/rbot/blob/main/manual/markets.md)
- [Order lifecycle and recovery](https://github.com/yasstake/rbot/blob/main/manual/real-orders.md)

Backtests simulate fills and cannot guarantee future performance. The Python
library also supports live trading, which can incur real losses. Order fills, cancels and
account updates of `real_run` have not been verified on a real exchange yet. Keep order
permissions disabled for research. Distributed under LGPL-3.0-or-later.
