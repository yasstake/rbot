"""What this rbot installation can do, checked against the real objects. No network access."""
from inspect import signature
from pathlib import Path
from typing import Any, Dict, Optional
import os
import sys

import rbot
from rbot import Runner

# Runner methods that are not a way to run a strategy.
INTERNAL = {"reset_count"}
UPGRADE = ("Ask the user to upgrade rbot to 0.5.1 or later (see https://github.com/yasstake/rbot) "
           "and restart this server.")
PYTHON_CHECK = ("python -c \"import rbot; print(rbot.__version__, "
                "hasattr(rbot.Runner, 'back_test_multi'))\"")
EXAMPLES = {"single_market_backtest": "example_single.py", "multi_market_backtest": "example_multi.py",
            "improve_strategy": "example_study.py"}
IMPROVE_STRATEGY = [
    "Get the data ready (topic prepare_data) and agree with the user on the market, the idea and the period.",
    "Create one rbot.Study for the idea. Give most days to explore, and keep the latest weeks as holdout. "
    "Never look at trades or bars of the holdout, not with the data tools either: call get_data_coverage for the "
    "explore days alone and use that dataset_id. held_back_by_study in a result means that you asked for the holdout.",
    "Write the strategy as in topic single_market_backtest or multi_market_backtest. Keep every setting in "
    "agent.params, so that it is recorded. A minute without trades has no bar in session.ohlcv, so do not wait "
    "for a full number of bars. If a run has few fills, first check how often the strategy could decide.",
    "Offer improvements on your own whenever a result suggests one: up to three at a time, each with "
    "study.propose(change, reason, tries, params). Proposing needs no permission and runs nothing.",
    "Show the user the text of each proposal and wait. Only after their yes call study.approve with their "
    "words. An approval covers that proposal only, never a later one. Never approve for the user.",
    "Within the approved scope work on your own: call study.run with a new agent object and a note that says "
    "what changed and why, one thing at a time, for a reason from the explore part. A grid search is many tries.",
    "Follow next_step in the result. For anything outside the scope, or when its tries are used, report what you "
    "learned, propose again and wait. Do not start another study on the same data to get more tries.",
    "Tell the user the number of tries, the explore and evaluate results and the checks, also when all "
    "failed. Ask before study.final, because the holdout works once, and pass their answer as user_words.",
    "If the holdout confirms the candidate, suggest dry_run or dry_run_multi. Never start a real run.",
]
PREPARE_DATA = [
    "Call get_data_coverage for each market with the UTC dates you need, end day included.",
    "If it returns suggested_commands, show them to the user to run in a terminal with the same "
    "RBOT_DB_ROOT, and wait. Do not run them, and do not fetch the data another way.",
    "Call get_data_coverage again. Days in needs_review cannot be fixed this way; report them.",
    "Runner reads the same stored days. Python and this server must use the same RBOT_DB_ROOT.",
]


def _python():
    """How to reach the same rbot from the user's Python."""
    version = rbot.__version__
    # Alpha releases are on GitHub only, not on PyPI.
    source = ("--find-links https://github.com/yasstake/rbot/releases/expanded_assets/v%s " % version
              if "a" in version else "")
    return dict(python_check=PYTHON_CHECK,
                python_setup="If rbot is missing there: uv run --python 3.12 %s--with rbot==%s python your_bot.py"
                % (source, version))


def _exchanges():
    """The names to import, so that an AI need not guess them."""
    names = [name for name in ("Binance", "Bitbank", "Bybit", "Hyperliquid") if hasattr(rbot, name)]
    return dict(classes={name.lower(): "rbot." + name for name in names},
                open="exchange = rbot.Bitbank(production=True); market = exchange.open_market('BTC/JPY'). The same for "
                     "every class, with a unified symbol.")


def _includes_end_day():
    from .history import DAY, interval
    try:
        first, stop = interval("2025-01-01", "2025-01-01")
    except ValueError:
        return False
    return stop - first == DAY


def _features():
    def runner(name, method, use_for, limits, topic=False):
        row = dict(name=name, available=callable(getattr(Runner, method, None)), use_for=use_for,
                   entry="rbot.Runner." + method, runs_in="user_python", limits=limits)
        if not row["available"]:
            row.update(reason="RUNNER_METHOD_MISSING: this rbot build has no Runner." + method, enable=UPGRADE)
        if topic:
            row["topic"] = name
        return row

    def tool(name, entry, use_for, limits):
        return dict(name=name, available=True, use_for=use_for, entry=entry, runs_in="mcp_tool", limits=limits)

    evaluate = tool("run_builtin_strategy", "evaluate_strategy_plan",
                    "Back test a built-in strategy and save the result",
                    "Only spot_breakout_v1 and two_venue_spread_v1.")
    if os.getenv("RBOT_AI_EVALUATE") != "1":
        evaluate.update(available=False, reason="DISABLED_BY_DEFAULT: RBOT_AI_EVALUATE is not 1",
                        enable="Ask the user to add RBOT_AI_EVALUATE=1 to this server's env and restart it.")
    return [
        runner("single_market_backtest", "back_test", "Back test your own strategy on one market",
               "Trade data only. No order book, queue or latency.", topic=True),
        runner("multi_market_backtest", "back_test_multi",
               "Back test your own strategy on several markets or exchanges at once, such as arbitrage",
               "Models latency, late cancels and traded volume. No order book, queue, transfers or "
               "funding.", topic=True),
        dict(name="improve_strategy", available=hasattr(rbot, "Study"),
             use_for="Improve or tune your own strategy over many back tests and see when it is overfitted",
             entry="rbot.Study", runs_in="user_python", topic="improve_strategy",
             limits="Shows how likely a result is luck, and never proves that it is not. Counts only runs in the "
                    "same data folder."),
        tool("run_history", "list_runs", "List and compare the user's earlier runs with source runner",
             "Runs of this data folder without record=False. Needs the same RBOT_DB_ROOT. More in rbot.runs."),
        tool("compare_two_markets", "analyze_spread", "Measure the price gap between two markets",
             "Last trade prices, not executable quotes. Up to 24 hours per call."),
        tool("check_builtin_strategy", "validate_strategy_plan", "Check a plan for a built-in strategy",
             "Only spot_breakout_v1 and two_venue_spread_v1. For any other logic use a Runner back test."),
        evaluate,
        tool("query_trades", "get_data_coverage", "Inspect stored trades, bars and order flow",
             "binance, bitbank and bybit, completed UTC days. Then use get_ticks, get_ohlc, get_ohlcvv, "
             "analyze_tick_flow and the other data tools."),
        tool("aggregate_trades", "query_trades", "Filter, group and aggregate the trades of a whole period in one call",
             "Fixed groups and metrics. For any other calculation use load_trades."),
        dict(name="load_trades", available=True, use_for="Analyze verified trades with Polars in your own Python",
             entry="rbot.ai.scan_trades", runs_in="user_python",
             limits="Read only. Needs get_data_coverage to report every day as ok. Never downloads."),
        tool("analyze_order_book", "analyze_board", "Measure spread, depth and market order cost in a recorded order book",
             "Recordings of up to an hour by the user, see list_board_captures. Not used by back tests."),
        dict(name="record_order_book", available=True, use_for="Record a live order book and its trades",
             entry="rbot-ai capture_board", runs_in="user_terminal",
             limits="No MCP tool records. Show the command of list_board_captures to the user and wait for their yes. "
                    "binance, bitbank, bybit and hyperliquid. "
                    "Past order books cannot be fetched."),
        dict(name="prepare_data", available=True, use_for="Get missing trade data",
             entry="get_data_coverage", runs_in="user_terminal",
             limits="The user runs the suggested_commands. This server never downloads.", topic="prepare_data"),
        runner("dry_run", "dry_run", "Run a one-market strategy on live data with simulated orders",
               "One market. Needs a network connection."),
        runner("multi_market_dry_run", "dry_run_multi",
               "Run a multi_market_backtest agent unchanged on live data with simulated orders",
               "Needs a network connection. No API keys and no real orders. The user runs it; see topic "
               "multi_market_backtest."),
        runner("real_run", "real_run", "Run a one-market strategy with real orders",
               "One market. Uses the user's API keys and money. Never start it for the user. "
               "Refused in a process with RBOT_PUBLIC_ONLY set; never remove that setting."),
        runner("share_live_data", "start_proxy", "Relay live market data to several running strategies",
               "Only for dry_run and real_run with client=True."),
    ]


def _example(topic):
    return Path(__file__).with_name(EXAMPLES[topic]).read_text(encoding="utf-8")


def get_capabilities(topic: Optional[str] = None) -> Dict[str, Any]:
    """Call this before writing any back test, simulator, arbitrage bot or data downloader.
    Lists what this rbot installation can do: back test your own Python strategy on one market or
    on several exchanges at once, compare markets, query trades. Says what is unavailable and how to
    enable it. topic single_market_backtest or multi_market_backtest returns the signature, callbacks,
    fill model, limits and a runnable example; prepare_data returns how to get missing data;
    improve_strategy returns how to tune a strategy over many runs without overfitting unnoticed."""
    features = _features()
    topics = [row["topic"] for row in features if "topic" in row]
    head = dict(schema_version=1, rbot_version=rbot.__version__, end_day_included=_includes_end_day())
    if topic is None:
        return dict(
            **head,
            available_describes="This server's Python environment. The user's Python may have another rbot or "
                                "none; run python_check there first.",
            **_python(), features=features, topics=topics,
            if_nothing_fits="Tell the user what is missing before you use or write anything else.")
    if topic not in topics:
        raise ValueError("UNKNOWN_TOPIC")
    feature = next(row for row in features if row.get("topic") == topic)
    result = dict(**head, topic=topic, feature=feature)
    if topic == "prepare_data":
        return dict(**result, steps=PREPARE_DATA)
    if topic == "improve_strategy":
        study = getattr(rbot, "Study", None)
        return dict(**result, **_python(), exchanges=_exchanges(), steps=IMPROVE_STRATEGY, reference=study and "\n\n".join(
            (sys.modules[study.__module__].__doc__, study.__doc__, study.run.__doc__, study.final.__doc__)),
            example=_example(topic))
    result.update(results="In the returned sessions, and in list_runs with source runner. trace_order covers only "
                          "built-in strategies. For more than a few runs use topic improve_strategy.")
    result.update(**_python(), exchanges=_exchanges(), signature=None, reference=None, example=None)
    if feature["available"]:
        name = feature["entry"].rsplit(".", 1)[1]
        method = getattr(Runner, name)
        result.update(signature=name + str(signature(method)).replace("self, /, ", ""), reference=method.__doc__,
                      example=_example(topic))
        if topic == "multi_market_backtest" and hasattr(Runner, "dry_run_multi"):
            live = Runner.dry_run_multi
            result["live"] = dict(signature="dry_run_multi" + str(signature(live)).replace("self, /, ", ""),
                                  reference=live.__doc__)
    return result
