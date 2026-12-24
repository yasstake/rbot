"""Local research tools. No exchange execution interface."""
from typing import Any, Dict
from functools import wraps
import argparse
import json
import os
import sys
from typing import Optional

from rbot import Binance, Bitbank, Bybit, MarketCatalog

VENUES = {"binance": Binance, "bitbank": Bitbank, "bybit": Bybit}


def page(items, offset, limit):
    if offset < 0 or not 1 <= limit <= 200:
        raise ValueError("INVALID_PAGE")
    return dict(schema_version=1, items=items[offset:offset + limit],
                next_offset=offset + limit if offset + limit < len(items) else None)


def list_markets(exchange: str, category: str = "spot", symbol: Optional[str] = None,
                 active_only: bool = True, offset: int = 0, limit: int = 50) -> Dict[str, Any]:
    """Inspect embedded market definitions. Specify swap for Bybit linear contracts."""
    if exchange not in VENUES or category not in ("spot", "swap"):
        raise ValueError("INVALID_MARKET")
    names = sorted(MarketCatalog.symbols(exchange, category, active_only))
    if symbol is not None:
        names = [name for name in names if name == symbol]
    result = page(names, offset, limit)
    adapter = VENUES[exchange]()
    result.update(exchange=exchange, category=category, catalog=MarketCatalog.status(exchange),
                  ai_history_supported=category == "spot" or exchange == "bybit",
                  ai_strategy_supported=category == "spot",
                  ai_strategies=(["spot_breakout_v1"] if category == "spot" else [])
                  + (["two_venue_spread_v1"] if category == "spot" or exchange == "bybit" else []))
    result["items"] = [
        dict(symbol=name, active=MarketCatalog.market(exchange, name).active,
             capabilities=adapter.capabilities(name), coverage=None,
             coverage_reason="not_inspected")
        for name in result["items"]
    ]
    return result


def _public_tool(fn):
    @wraps(fn)
    def public(**kwargs):
        try:
            return fn(**kwargs)
        except ValueError as exc:
            code = str(exc)
            if code.isidentifier() and code.isupper():
                raise ValueError(code) from None
            raise ValueError("INVALID_REQUEST") from None
        except Exception:
            raise ValueError("RESEARCH_TOOL_FAILED") from None
    return public


def main():
    from .history import get_data_coverage, get_ohlc, get_ohlcv, analyze_market, sync, index_history
    from .flow import get_ticks, get_tick_bars, get_volume_bars, get_trade_context, analyze_tick_flow
    from .research import (validate_strategy_plan, evaluate_strategy_plan,
                           list_runs, trace_order, compare_runs)
    from .arbitrage import analyze_spread
    from .storage import get_storage_info
    os.environ["RBOT_PUBLIC_ONLY"] = "1"
    tools = (list_markets, get_storage_info, get_data_coverage, get_ticks, get_trade_context, get_tick_bars,
             get_volume_bars, analyze_tick_flow, get_ohlc, get_ohlcv, analyze_market,
             analyze_spread, validate_strategy_plan, list_runs, trace_order, compare_runs)
    if os.getenv("RBOT_AI_EVALUATE") == "1":
        tools += (evaluate_strategy_plan,)
    commands = {fn.__name__: fn for fn in (*tools, sync, index_history)}
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=[*commands, "serve", "mcp_config"])
    parser.add_argument("arguments", nargs="?", default="{}", help="JSON object, or a client name for mcp_config")
    args = parser.parse_args()
    if args.command == "mcp_config":
        from .setup import render, render_all
        try:
            print(render_all() if args.arguments == "{}" else render(args.arguments))
        except ValueError as exc:
            parser.error(str(exc))
        return
    if args.command == "serve":
        if sys.version_info < (3, 10):
            parser.error("MCP requires Python 3.10 or later")
        try:
            from mcp.server.fastmcp import FastMCP
        except ModuleNotFoundError as exc:
            if exc.name != "mcp":
                raise
            parser.error('The MCP library is missing. Run: python -m pip install "mcp>=1.10,<2"')
        # Load native modules before the server starts waiting on stdin. Loading
        # them inside a tool call can hang on Windows while that read is pending.
        # pyarrow imports pandas by itself when it converts values.
        import pandas  # noqa: F401
        import pyarrow.compute  # noqa: F401
        import pyarrow.csv  # noqa: F401
        import pyarrow.dataset  # noqa: F401
        import pyarrow.parquet  # noqa: F401
        server = FastMCP("rbot", instructions=(
            "Use get_data_coverage first for binance, bitbank or bybit, UTC dates from start through end, end day included. "
            "Pass the same exchange, unified symbol and dataset_id for tick queries, get_trade_context, get_ohlc and get_volume_bars. "
            "For two markets, get a dataset_id for each over the same dates, compare prices with analyze_spread, "
            "then check a two_venue_spread_v1 plan with validate_strategy_plan. "
            "Cite actual trade IDs and periods. Never infer trade sequence from candles. "
            "Distinguish simulated fills from observed trades. Report untested ideas as such. "
            "When get_data_coverage returns suggested_commands, show them to the user to run in a terminal "
            "with the same RBOT_DB_ROOT, then call get_data_coverage again. Never run them yourself. "
            "Use get_storage_info for the data location and disk usage. "
            "Days in needs_review cannot be fixed by these commands; report them."
        ))
        for fn in tools:
            server.tool()(_public_tool(fn))
        server.run(transport="stdio")
        return
    try:
        result = commands[args.command](**json.loads(args.arguments))
    except (ValueError, TypeError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        raise SystemExit(2)
    print(json.dumps(result, allow_nan=False))
