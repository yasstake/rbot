# rbot

Research crypto markets and replay individual trades with a Rust engine and a Python API.
The package includes adapters for Binance, Bybit and Bitbank.

## Install

Use a virtual environment. Install the core package or add the optional MCP server
(Python 3.10 or later). Python 3.12 is recommended.

```sh
python -m pip install --pre rbot
# With the optional MCP server
python -m pip install --pre "rbot[ai]"
```

Prebuilt wheels are also attached to each [GitHub release](https://github.com/yasstake/rbot/releases):

```sh
python -m pip install --find-links https://github.com/yasstake/rbot/releases/expanded_assets/v0.4.0a1 "rbot[ai]==0.4.0a1"
```

The 0.4 series starts with prereleases. For stable releases omit `--pre`.
When a compatible wheel is unavailable, a source build requires a Rust toolchain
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
rbot-ai mcp_config   # print setup for Claude, ChatGPT and Codex
rbot-ai serve
```

The local stdio server reads previously indexed archives. Use the CLI to download
public data separately. Query individual trades, time bars, tick bars, volume
bars and trade context. Strategy replay is opt-in. MCP provides no live order tools.

- [MCP setup and data preparation](https://github.com/yasstake/rbot/blob/main/doc/ai-ticks.md)
- [Market catalog](https://github.com/yasstake/rbot/blob/main/doc/market-catalog.md)
- [Order lifecycle and recovery](https://github.com/yasstake/rbot/blob/main/doc/order-lifecycle.md)

Backtests simulate fills and cannot guarantee future performance. The Python
library also supports live trading, which can incur real losses. Keep order
permissions disabled for research. Distributed under LGPL-3.0-or-later.
