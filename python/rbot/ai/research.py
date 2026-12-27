"""Opt-in local strategy validation and stored research results."""
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, Optional

from rbot import get_data_root, MarketCatalog, runs
from . import VENUES, arbitrage, page
from .history import get_data_coverage, periods, shift

ENGINE = "spot_breakout_v1"
LIMITS = {"lookback": (1,168), "hold_hours": (1,168), "min_buy_pct": (0,100),
          "fee_bps": (0,1000), "slippage_bps": (0,1000), "min_trades": (1,100000),
          "max_drawdown_pct": (0,100)}
REQUIRED = set(LIMITS) | {"strategy","symbol","start","split","end","dataset_id",
                          "capital","quantity","hours_utc"}


def validate_strategy_plan(plan: Dict[str, Any]) -> Dict[str, Any]:
    """Check a plan for spot_breakout_v1 (one market) or two_venue_spread_v1 (two markets).

    spot_breakout_v1: Optional exchange: binance, bybit or bitbank spot.
    UTC dates start < split <= end, end day included; the split day opens the evaluation. capital and quantity
    are positive decimal strings. Integer lookback/hold_hours, hours_utc (list),
    min_buy_pct (inclusive), optional max_buy_pct (exclusive), fee_bps, slippage_bps, min_trades, max_drawdown_pct.

    two_venue_spread_v1: sells the dearer and buys the cheaper market when price_a/price_b leaves
    its trailing mean, closes when it returns. legs: list of two {exchange, symbol, dataset_id,
    integer fee_bps and slippage_bps} with the same base coin (Bybit linear allowed). UTC dates
    start < split <= end, end day included. capital (quote currency of the first leg) and quantity (base coin) are
    positive decimal strings. quote_rate (decimal string) converts the quote currency of the second
    leg into that of the first, required when they differ. Integers: lookback_min, entry_bps >
    exit_bps, hold_sec, max_price_age_sec, latency_ms, min_trades, max_drawdown_pct."""
    if plan.get("strategy") == arbitrage.ENGINE:
        errors = arbitrage.validate(plan)
        return dict(schema_version=1,valid=not errors,errors=errors,required=sorted(arbitrage.REQUIRED))
    errors = ["missing:"+key for key in sorted(REQUIRED-plan.keys())]
    if "max_buy_pct" in plan:
        upper = plan["max_buy_pct"]
        lower = plan.get("min_buy_pct")
        if type(upper) is not int or type(lower) is not int or not lower < upper <= 100:
            errors.append("invalid:max_buy_pct")
    venue = plan.get("exchange", "binance")
    if not isinstance(venue, str) or venue not in VENUES or ":" in str(plan.get("symbol")):
        errors.append("UNSUPPORTED_SPOT_MARKET")
    if plan.keys()-REQUIRED-{"max_buy_pct", "exchange"} or plan.get("strategy") != ENGINE:
        errors.append("UNSUPPORTED_PLAN")
    for key,(low,high) in LIMITS.items():
        value = plan.get(key)
        if type(value) is not int or not low <= value <= high:
            errors.append("invalid:"+key)
    for key in ("capital","quantity"):
        value = plan.get(key)
        if not isinstance(value,str) or not re.fullmatch(r"[0-9]{1,12}(\.[0-9]{1,12})?",value) or not Decimal(value):
            errors.append("invalid:"+key)
    hours = plan.get("hours_utc")
    if not isinstance(hours,list) or not 1 <= len(hours) <= 24 or any(
            type(h) is not int or not 0 <= h <= 23 for h in hours):
        errors.append("INVALID_HOURS")
    if not errors:
        try:
            periods(plan)
            info = get_data_coverage(plan["symbol"],plan["start"],plan["end"],venue)
            if info["verified_days"] != len(info["days"]) or info["dataset_id"] != plan["dataset_id"]:
                errors.append("INCOMPLETE_OR_STALE")
        except (ValueError,TypeError):
            errors.append("INVALID_MARKET_OR_DATES")
    return dict(schema_version=1,valid=not errors,errors=errors,required=sorted(REQUIRED))


def database():
    return Path(get_data_root())/"ai-research.sqlite"


def evaluate_strategy_plan(plan: Dict[str, Any]) -> Dict[str, Any]:
    """Replay a plan that validate_strategy_plan accepts against indexed ticks, one market or two.
    Never sends orders. Stores research results locally."""
    check = validate_strategy_plan(plan)
    if not check["valid"]:
        return dict(**check,status="not_evaluated")
    pair = plan["strategy"] == arbitrage.ENGINE
    # Before a saved result is returned, and here because the worker has a data root of its own.
    first,_,last = periods(plan)
    configs = [json.loads(repr(MarketCatalog.market(leg.get("exchange","binance"),leg["symbol"])))
               for leg in plan.get("legs",[plan])]
    try:
        runs.held_back([runs.market_id(dict(exchange=c["exchange_name"],production=True,category=c["trade_category"],
                                            symbol=c["unified_symbol"])) for c in configs],first,last)
    except (ValueError,RuntimeError) as error:
        return dict(check,valid=False,errors=["HELD_BACK_BY_STUDY" if isinstance(error,ValueError)
                                              else "RUN_HISTORY_UNREADABLE"],reason=str(error),status="not_evaluated")
    symbol = arbitrage.label(plan) if pair else plan["symbol"]
    # The same two markets in the other order are the same data.
    swapped = arbitrage.label(dict(plan, legs=plan["legs"][::-1])) if pair else symbol
    venue = plan.get("exchange", "binance")
    if venue == "binance":
        plan = {k:v for k,v in plan.items() if k != "exchange"}
    raw = json.dumps(plan,sort_keys=True)
    run = hashlib.sha256((MarketCatalog.version()+raw).encode()).hexdigest()
    # The end column has always held the day after the last one. Keep it, so that
    # runs saved before plans included their end day still compare correctly.
    stop = shift(plan["end"],1)
    with sqlite3.connect(database()) as db:
        db.execute("CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,symbol TEXT,start TEXT,end TEXT,report TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS failures(id TEXT,symbol TEXT,start TEXT,end TEXT,reason TEXT,plan TEXT)")
        db.execute("BEGIN IMMEDIATE")
        saved = db.execute("SELECT report FROM runs WHERE id=?",(run,)).fetchone()
        if saved:
            return dict(summary(json.loads(saved[0])),trials=trials(db,symbol,swapped,plan,stop,venue))
        reused = db.execute("SELECT 1 FROM runs WHERE symbol IN (?,?) AND start<? AND end>? "
                            "AND coalesce(json_extract(report, '$.plan.exchange'), 'binance')=?",
                            (symbol,swapped,stop,plan["split"],venue)).fetchone()
        def failed(reason):
            # Failures count as tries nowhere, but hiding them would hide that the idea was tried.
            db.execute("INSERT INTO failures VALUES(?,?,?,?,?,?)",(run,symbol,plan["start"],stop,reason,raw))
            return dict(schema_version=1,status="inconclusive",reason=reason,
                        trials=trials(db,symbol,swapped,plan,stop,venue))
        if db.execute("SELECT count(*) FROM runs").fetchone()[0] >= 100:
            return dict(schema_version=1,status="inconclusive",reason="RUN_LIMIT")
        with tempfile.TemporaryDirectory() as tmp:
            # Only the local server operator can enable longer jobs.
            extended = os.getenv("RBOT_AI_LONG_REPLAY") == "1"
            env = dict(HOME=tmp, RBOT_AI_LONG_REPLAY="1" if extended else "0", POLARS_MAX_THREADS="2", RAYON_NUM_THREADS="2", RBOT_PUBLIC_ONLY="1", RBOT_DB_ROOT=str(database().parent.parent))
            if os.name == "nt":
                env.update(SYSTEMROOT=os.environ["SYSTEMROOT"], USERPROFILE=tmp, TEMP=tmp, TMP=tmp)
            try:
                proc = subprocess.run([sys.executable,"-I","-m","rbot.ai.worker"],input=raw,
                                      cwd=tmp,env=env,capture_output=True,text=True,timeout=720 if extended else 180)
            except subprocess.TimeoutExpired:
                return failed("TIME_LIMIT")
            if proc.returncode:
                known = re.search(r"^ValueError: (FILL_LIMIT|INSUFFICIENT_SIMULATED_CAPITAL)$",proc.stderr,re.M)
                return failed(known[1] if known else "REPLAY_FAILED")
            results = json.loads(proc.stdout.splitlines()[-1])
        a,b = (results["evaluate"][k] for k in ("base","candidate"))
        if reused:
            status = "exploratory_only"
        elif pair:
            # The base leaves costs out, so the candidate has to earn money by itself.
            if b["completed"] < plan["min_trades"]:
                status = "inconclusive"
            elif (Decimal(b["return_ratio"]) > 0 and
                  Decimal(b["max_drawdown"])*100 <= plan["max_drawdown_pct"]):
                status = "historical_criteria_met"
            else:
                status = "rejected"
        elif min(a["completed"],b["completed"]) < plan["min_trades"]:
            status = "inconclusive"
        elif (Decimal(b["return_ratio"]) > Decimal(a["return_ratio"]) and
              Decimal(b["max_drawdown"])*100 <= plan["max_drawdown_pct"]):
            status = "historical_criteria_met"
        else:
            status = "rejected"
        report = dict(schema_version=1,**({} if pair else dict(exchange=venue)),run_id=run,plan=plan,end_inclusive=True,status=status,results=results,
                      catalog_version=MarketCatalog.version(),
                      model=arbitrage.MODEL if pair else "simulated prints, capped by tick size; no book or queue")
        db.execute("INSERT INTO runs VALUES(?,?,?,?,?)",
                   (run,symbol,plan["start"],stop,json.dumps(report)))
        tried = trials(db,symbol,swapped,plan,stop,venue)
    return dict(summary(report),trials=tried)


def trials(db,symbol,swapped,plan,stop,venue):
    """Built-in plans that were evaluated on the same market and an overlapping period."""
    count = db.execute("SELECT count(*) FROM runs WHERE symbol IN (?,?) AND start<? AND end>? AND "
                       "coalesce(json_extract(report, '$.plan.exchange'), 'binance')=?",
                       (symbol,swapped,stop,plan["start"],venue)).fetchone()[0]
    return dict(evaluated_plans=count,meaning="The more plans were tried on the same data, the more likely "
                "the best result is luck. Tell the user this number.")


def summary(report):
    for period in report["results"].values():
        for item in period.values():
            orders = item.pop("orders")
            item["order_count"] = len(orders)
            item["fill_count"] = sum(len(o["fills"]) for o in orders)
    return report


def read_run(run_id):
    if database().exists():
        with sqlite3.connect(database().as_uri()+"?mode=ro",uri=True) as db:
            row = db.execute("SELECT report FROM runs WHERE id=?",(run_id,)).fetchone()
            if row:
                report = json.loads(row[0])
                if not report.get("end_inclusive"):
                    # Saved when the plan end was exclusive: show it the current way.
                    report["plan"]["end"] = shift(report["plan"]["end"],-1)
                    report["end_inclusive"] = True
                return report
    raise ValueError("NOT_FOUND")


def list_runs(offset: int=0,limit: int=50,source: str="built_in") -> Dict[str, Any]:
    """List saved runs, newest first. source "built_in": the built-in strategies. source "runner":
    back tests, dry runs and real runs of the user's own strategies, with their parameters, results and
    `trials`, the number of settings tried on the same data. Always tell the user that number together
    with a result. Amounts are in quote_currency, end day included. No API keys or account data."""
    page([],offset,limit)
    if source == "runner":
        # get_run and rbot.runs in Python have the daily values and everything else.
        result = page(runs.list_runs(offset,limit+1),0,limit)
        if result["next_offset"]:
            result["next_offset"] += offset
        return dict(result,source=source)
    if source != "built_in":
        raise ValueError("UNKNOWN_SOURCE")
    if not database().exists():
        return page([],offset,limit)
    with sqlite3.connect(database().as_uri()+"?mode=ro",uri=True) as db:
        rows = db.execute("SELECT id,symbol,start,end,coalesce(json_extract(report, '$.plan.exchange'), 'binance'),"
                          "json_extract(report, '$.plan.legs') FROM runs ORDER BY rowid DESC LIMIT ? OFFSET ?",
                          (limit+1,offset)).fetchall()
    result = page([dict(run_id=i,symbol=s,start=a,end=shift(b,-1),**(dict(legs=[
        {k: leg[k] for k in ("exchange","symbol")} for leg in json.loads(legs)]) if legs else dict(exchange=e)))
        for i,s,a,b,e,legs in rows],0,limit)
    if result["next_offset"]:
        result["next_offset"] += offset
    with sqlite3.connect(database().as_uri()+"?mode=ro",uri=True) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='failures'").fetchone():
            result["failed_attempts"] = [dict(symbol=s,start=a,end=shift(b,-1),reason=r) for s,a,b,r in db.execute(
                "SELECT symbol,start,end,reason FROM failures ORDER BY rowid DESC LIMIT 20")]
    return result


def get_study(name: Optional[str]=None) -> Dict[str, Any]:
    """State of a strategy search with rbot.Study: every setting that was tried, which candidates pass,
    what luck alone would give after that many tries, and next_step. Without a name: list the studies.
    See get_capabilities topic improve_strategy."""
    from rbot import study
    if name is None:
        return dict(schema_version=1,items=study.list_studies())
    result = study.report(name)
    hidden = max(0,len(result["candidates"])-50)
    return dict(result,schema_version=1,candidates=result["candidates"][:50],candidates_not_shown=hidden)


def trace_order(run_id: str,order_id: str,variant: str="candidate",period: str="evaluate",
                offset: int=0,limit: int=50) -> Dict[str, Any]:
    """Built-in strategies only: follow a simulated order (1-based ID) to actual trade IDs and cash changes."""
    report = read_run(run_id)
    if variant not in ("candidate","base") or period not in ("explore","evaluate"):
        raise ValueError("NOT_FOUND")
    for order in report["results"][period][variant]["orders"]:
        if order["order_id"] == order_id:
            fills = page(order.pop("fills"),offset,limit)
            plan = report["plan"]
            leg = plan["legs"][arbitrage.NAMES.index(order["leg"])] if "leg" in order else plan
            return dict(**fills,order=order,plan=plan,exchange=leg.get("exchange","binance"),symbol=leg["symbol"])
    raise ValueError("NOT_FOUND")


def compare_runs(base_run_id: str,candidate_run_id: str) -> Dict[str, Any]:
    """Compare two runs on the same data. Built-in strategies: also the same split and capital. For runs
    of source "runner": differing parameters, results of the candidate minus the base, and trials_now,
    the number of settings tried on the data. Tell the user that number."""
    # IDs of the built-in strategies have 64 characters. The others may be shortened, as in next_step.
    ids = [len(i) <= 32 for i in (base_run_id,candidate_run_id)]
    if all(ids):
        return dict(runs.compare_runs(base_run_id,candidate_run_id),schema_version=1)
    if any(ids):
        return dict(schema_version=1,status="INCOMPARABLE",fields=["source"])
    a,b = read_run(base_run_id),read_run(candidate_run_id)
    def data(plan):
        return [(leg.get("exchange","binance"),leg["symbol"],leg["dataset_id"]) for leg in plan.get("legs",[plan])]
    different = [k for k in ("dataset_id","split","capital","strategy","symbol","quote_rate")
                 if a["plan"].get(k)!=b["plan"].get(k)]
    if "legs" in a["plan"] and "legs" in b["plan"] and data(a["plan"]) != data(b["plan"]):
        different.append("legs")
    if different:
        return dict(schema_version=1,status="INCOMPARABLE",fields=different)
    left,right = [r["results"]["evaluate"]["candidate"] for r in (a,b)]
    from itertools import zip_longest
    divergence = None
    for x,y in zip_longest(left["orders"],right["orders"]):
        def key(o):
            return o["timestamp_us"],o["side"],o.get("leg"),Decimal(o.get("size","0")),o["fills"][0]["trade_id"] if o["fills"] else None
        if not x or not y or key(x) != key(y):
            divergence = [o["order_id"] if o else None for o in (x,y)]
            break
    delta = {k:str(Decimal(right[k])-Decimal(left[k])) for k in
             ("net_realized","unrealized","fees","return_ratio","max_drawdown","completed")}
    return dict(schema_version=1,delta=delta,first_order_difference=divergence,
                base=summary(a),candidate=summary(b))
