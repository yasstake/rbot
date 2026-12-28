"""Local research tools. No exchange execution interface."""
from typing import Any, Dict
from functools import wraps
from inspect import signature
import argparse
import json
import os
import sys
from typing import Optional

import rbot
from rbot import Binance, Bitbank, Bybit, MarketCatalog, Runner

# Clients may cut this text or show only its start, so the first paragraph (512 characters
# for Codex) must stand on its own.
INSTRUCTIONS = (
    "rbot is a crypto back testing framework, not only a data server. It back tests the user's own Python "
    "strategies on one or several exchanges at once (arbitrage). Before you write any back test, simulator "
    "or data downloader, call get_capabilities. To improve or tune a strategy, use rbot.Study (topic "
    "improve_strategy) and try only what the user agreed to. If rbot cannot do the task, tell the user why "
    "before using anything else. Let the user run suggested_commands; never run them or fetch the data "
    "another way.\n\n"
    "Data queries: call get_data_coverage first for binance, bitbank or bybit, with UTC dates from start "
    "through end, end day included. Pass the same exchange, unified symbol, start, end and "
    "dataset_id to the other data tools. The user runs suggested_commands in a terminal with the same RBOT_DB_ROOT; then call "
    "get_data_coverage again. These commands cannot fix days in needs_review; report them. "
    "query_trades aggregates the whole period; use it before paging trades. "
    "get_storage_info gives the data location and disk usage. "
    "Order books: list_board_captures, then analyze_board.\n\n"
    "Strategies: your own logic runs through Runner in the user's Python, not through these tools. "
    "validate_strategy_plan covers only the built-in spot_breakout_v1 and two_venue_spread_v1. "
    "Read get_capabilities topic improve_strategy before the second back test of a strategy: rbot.Study "
    "counts the tries, locks away test data and tells the next step. "
    "Offer concrete improvements on your own, with a reason, but try them only after the user agreed, and "
    "only within what they agreed to. "
    "list_runs with source runner and get_study show what was tried. For two markets, get a "
    "dataset_id for each over the same dates and compare prices with analyze_spread first.\n\n"
    "Reporting: cite actual trade IDs and periods. Never infer trade sequence from candles. Distinguish "
    "simulated fills from observed trades. Report untested ideas as such. With every back test result, tell "
    "how many settings were tried on the same data. Never call a result proof against overfitting."
)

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
                  + (["two_venue_spread_v1"] if category == "spot" or exchange == "bybit" else []),
                  # For the user's own strategies, unlike ai_strategies.
                  backtest=dict(single_market=hasattr(Runner, "back_test"),
                                multi_market=hasattr(Runner, "back_test_multi"), details="get_capabilities"))
    result["items"] = [
        dict(symbol=name, active=MarketCatalog.market(exchange, name).active,
             capabilities=adapter.capabilities(name), coverage=None,
             coverage_reason="not_inspected")
        for name in result["items"]
    ]
    return result


# What to do about an error. An AI that skipped get_data_coverage starts here.
HINTS = dict.fromkeys(("STALE_DATASET", "INCOMPLETE_DATA"),
                      ": call get_data_coverage for the same exchange, symbol and dates. If it returns "
                      "suggested_commands, show them to the user to run and wait. Then use its dataset_id.")
HINTS.update(
    UNKNOWN_CAPTURE=": call list_board_captures for the capture_id of each recording.",
    CAPTURE_IS_RECORDING=": wait until it ends. list_board_captures shows its status.",
    CAPTURE_IS_EMPTY=": it was cut off before its first 10 seconds were saved.",
    INVALID_PERIOD=": start and end are UTC times like 2026-12-28T03:21:08Z that overlap the capture.",
    INVALID_ORDER_SIZES=": give a list of up to 10 positive numbers.",
    INTERVAL_TOO_SHORT=": the series would have more than 200 rows. Use a longer interval_sec or a shorter period.")
HINTS["STALE_DATASET"] += (" A dataset_id fits only the exact start and end it was made for, not a part of that "
                           "period.")


def _hint(code):
    if code == "EXPECTED_1_TO_366_COMPLETED_UTC_DAYS":
        from .history import period_hint
        return period_hint()
    return HINTS.get(code, "")


def _public_tool(fn):
    @wraps(fn)
    def public(**kwargs):
        try:
            return fn(**kwargs)
        except ValueError as exc:
            code = str(exc)
            if code.isidentifier() and code.isupper():
                raise ValueError(code + _hint(code)) from None
            raise ValueError("INVALID_REQUEST") from None
        except Exception:
            raise ValueError("RESEARCH_TOOL_FAILED") from None
    return public


def main():
    from .capabilities import get_capabilities
    from .history import get_data_coverage, get_ohlc, get_ohlcv, get_ohlcvv, analyze_market, sync, index_history
    from .flow import get_ticks, get_tick_bars, get_volume_bars, get_trade_context, analyze_tick_flow
    from .research import (validate_strategy_plan, evaluate_strategy_plan,
                           list_runs, trace_order, compare_runs, get_study)
    from .arbitrage import analyze_spread
    from .query import query_trades
    from .storage import get_storage_info
    from .boards import capture_board, list_board_captures, keep_board_capture, delete_board_captures
    from .depth import analyze_board
    os.environ["RBOT_PUBLIC_ONLY"] = "1"
    tools = (get_capabilities, list_markets, get_storage_info, get_data_coverage, get_ticks, get_trade_context,
             get_tick_bars, get_volume_bars, analyze_tick_flow, get_ohlc, get_ohlcv, get_ohlcvv,
             query_trades, analyze_market, analyze_spread, validate_strategy_plan, list_runs, trace_order, compare_runs,
             get_study, list_board_captures, analyze_board)
    if os.getenv("RBOT_AI_EVALUATE") == "1":
        tools += (evaluate_strategy_plan,)
    commands = {fn.__name__: fn for fn in (*tools, sync, index_history, capture_board,
                                             keep_board_capture, delete_board_captures)}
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
        import polars  # noqa: F401
        import pyarrow.compute  # noqa: F401
        import pyarrow.csv  # noqa: F401
        import pyarrow.dataset  # noqa: F401
        import pyarrow.parquet  # noqa: F401
        server = FastMCP("rbot", instructions=INSTRUCTIONS)
        # FastMCP has no version argument and would report the version of the MCP library.
        server._mcp_server.version = rbot.__version__
        for fn in tools:
            options = {}
            if fn is get_capabilities and "meta" in signature(server.tool).parameters:
                # Claude Code shows only tool names at first. Keep this description visible.
                options["meta"] = {"anthropic/alwaysLoad": True}
            server.tool(**options)(_public_tool(fn))
        server.run(transport="stdio")
        return
    try:
        result = commands[args.command](**json.loads(args.arguments))
    except (ValueError, TypeError) as exc:
        print(json.dumps({"error": str(exc) + _hint(str(exc))}), file=sys.stderr)
        raise SystemExit(2)
    print(json.dumps(result, allow_nan=False))
    if args.command in ("sync", "index_history"):
        # For the person at the terminal. stdout stays JSON only.
        for row in result["not_available"]:
            print(row["message"], file=sys.stderr)
        if result["not_available"]:
            print("Run rbot-ai sync again after that time.", file=sys.stderr)
        print("%d of %d days are ready. Data folder: %s" % (
            result["verified_days"], len(result["days"]), result["saved_to"]), file=sys.stderr)


# At the end, because it uses the names above. For the user's Python: from rbot.ai import scan_trades
from .query import scan_trades  # noqa: E402,F401
