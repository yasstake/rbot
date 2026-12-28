"""Fixed two-venue spread model and price comparison. Never sends orders."""
from collections import deque
from decimal import Decimal as D
from heapq import merge
from typing import Any, Dict, List
import re

from rbot import MarketCatalog, Runner
from .history import get_data_coverage, interval, notes_holdout, periods, ticks

ENGINE = "two_venue_spread_v1"
MINUTE = 60_000000
SECOND = 1_000000
NAMES = ("a", "b")
LIMITS = {"lookback_min": (2, 1440), "entry_bps": (1, 10000), "exit_bps": (0, 10000),
          "hold_sec": (1, 604800), "max_price_age_sec": (1, 3600), "latency_ms": (1, 60000),
          "min_trades": (1, 100000), "max_drawdown_pct": (0, 100)}
REQUIRED = set(LIMITS) | {"strategy", "legs", "start", "split", "end", "capital", "quantity"}
LEG = {"exchange", "symbol", "dataset_id", "fee_bps", "slippage_bps"}
MODEL = ("simulated market orders, filled from later same-side prints up to their size; no book or queue. "
         "base has no fees, slippage_bps or volume cap and 1 ms delay. Funding, borrowing and transfers "
         "are not modelled, quote_rate is constant, and the sold leg assumes inventory or margin")


def positive(value):
    return (isinstance(value, str) and re.fullmatch(r"[0-9]{1,12}(\.[0-9]{1,12})?", value) is not None
            and D(value) > 0)


def quote(symbol):
    return symbol.split("/")[1].split(":")[0]


def label(plan):
    return " | ".join(leg["exchange"]+" "+leg["symbol"] for leg in plan["legs"])


def pair_errors(legs, rate, fields):
    if (not isinstance(legs, list) or len(legs) != 2
            or any(not isinstance(leg, dict) or leg.keys() != fields
                   or any(not isinstance(leg[k], str) for k in ("exchange", "symbol", "dataset_id"))
                   or not re.fullmatch(r"[^/:]+/[^/:]+(:[^/:]+)?", leg["symbol"]) for leg in legs)):
        return ["INVALID_LEGS"]
    a, b = legs
    errors = []
    if (a["exchange"], a["symbol"]) == (b["exchange"], b["symbol"]):
        errors.append("SAME_MARKET")
    if a["symbol"].split("/")[0] != b["symbol"].split("/")[0]:
        errors.append("DIFFERENT_BASE_CURRENCY")
    if rate is None:
        if quote(a["symbol"]) != quote(b["symbol"]):
            errors.append("QUOTE_RATE_REQUIRED")
    elif not positive(rate) or quote(a["symbol"]) == quote(b["symbol"]) and D(rate) != 1:
        errors.append("invalid:quote_rate")
    return errors


def validate(plan):
    errors = ["missing:"+key for key in sorted(REQUIRED-plan.keys())]
    if plan.keys()-REQUIRED-{"quote_rate"}:
        errors.append("UNSUPPORTED_PLAN")
    for key, (low, high) in LIMITS.items():
        value = plan.get(key)
        if type(value) is not int or not low <= value <= high:
            errors.append("invalid:"+key)
    errors += ["invalid:"+key for key in ("capital", "quantity") if not positive(plan.get(key))]
    legs = pair_errors(plan.get("legs"), plan.get("quote_rate"), LEG)
    if not legs and any(type(leg[k]) is not int or not 0 <= leg[k] <= 1000
                        for leg in plan["legs"] for k in ("fee_bps", "slippage_bps")):
        legs = ["invalid:fee_bps_or_slippage_bps"]
    errors += legs
    if not errors and plan["exit_bps"] >= plan["entry_bps"]:
        errors.append("invalid:exit_bps")
    if errors:
        return errors
    try:
        periods(plan)
        for name, leg in zip(NAMES, plan["legs"]):
            info = get_data_coverage(leg["symbol"], plan["start"], plan["end"], leg["exchange"])
            if info["verified_days"] != len(info["days"]) or info["dataset_id"] != leg["dataset_id"]:
                errors.append("INCOMPLETE_OR_STALE:"+name)
            try:
                # The price only matters for the minimum cost, which depends on the tape.
                MarketCatalog.market(leg["exchange"], leg["symbol"]).validate_market_order(
                    "Buy", D(plan["quantity"]), D(10)**9)
            except ValueError:
                errors.append("INVALID_QUANTITY:"+name)
    except (ValueError, TypeError):
        errors.append("INVALID_MARKET_OR_DATES")
    return errors


class SpreadAgent:
    """Trade when price_a / price_b leaves its trailing mean, close when it returns."""

    def __init__(self, plan, costs):
        self.plan = plan
        self.quantity = D(plan["quantity"])
        self.rate = dict(a=D(1), b=D(plan.get("quote_rate", "1")))
        self.fee = {n: D(leg["fee_bps"] if costs else 0)/10000 for n, leg in zip(NAMES, plan["legs"])}
        self.slip = {n: D(leg["slippage_bps"] if costs else 0)/10000 for n, leg in zip(NAMES, plan["legs"])}
        self.max_age = plan["max_price_age_sec"]*SECOND
        self.samples = deque()
        self.mean = None
        self.last = {}
        self.price = {}
        self.capital = self.cash = self.equity = self.peak = D(plan["capital"])
        self.position = dict(a=D(0), b=D(0))
        self.fees = self.drawdown = self.realized = self.max_unhedged = D(0)
        self.unhedged_us = self.now = 0
        self.orders = []
        self.open = {}
        self.entered = None
        self.completed = self.fill_count = 0
        self.counts = dict(a=0, b=0)
        self.months = {}

    def on_init(self, sessions):
        for session in sessions.values():
            session.clock_interval_sec = 60

    def on_backtest_trade(self, name, trade):
        # Not used for decisions: on_clock still has to run before this print counts.
        self.print = trade
        self.counts[name] += 1

    def ratio(self, now):
        if len(self.last) < 2:
            return None
        (time_a, price_a), (time_b, price_b) = self.last["a"], self.last["b"]
        oldest = now-self.max_age
        return price_a/price_b if time_a >= oldest and time_b >= oldest else None

    def on_clock(self, sessions, clock):
        ratio = self.ratio(clock)
        if ratio is not None:
            self.samples.append((clock, ratio))
        while self.samples and self.samples[0][0] <= clock-self.plan["lookback_min"]*MINUTE:
            self.samples.popleft()
        # Quiet minutes leave no sample. Half of the window is enough.
        enough = len(self.samples)*2 >= self.plan["lookback_min"]
        self.mean = sum(r for _, r in self.samples)/len(self.samples) if enough else None

    def on_tick(self, sessions, name, side, price, size):
        # Runs for every print, often tens of millions of times. Keep the idle path short.
        trade = self.print
        now = trade.time
        self.last[name] = (now, price)
        held = self.entered is not None
        if held:
            if self.position["a"]+self.position["b"]:
                self.unhedged_us += now-self.now
            self.now = now
            self.price[name] = trade.price
            self.mark()
            if self.open:
                return
        elif self.mean is None:
            return
        ratio = self.ratio(now)
        gap = None if ratio is None or self.mean is None else (ratio/self.mean-1)*10000
        if held:
            if gap is not None and abs(gap) <= self.plan["exit_bps"]:
                self.send(sessions, now, "spread_closed", gap)
            elif now-self.entered >= self.plan["hold_sec"]*SECOND:
                self.send(sessions, now, "holding_period_elapsed", gap)
        elif gap is not None and abs(gap) >= self.plan["entry_bps"]:
            self.entered = self.now = now
            self.send(sessions, now, "spread_opened", gap)

    def send(self, sessions, now, reason, gap):
        for name in NAMES:
            if reason == "spread_opened":
                side = "Sell" if (gap > 0) == (name == "a") else "Buy"
                size = self.quantity
            else:
                side = "Sell" if self.position[name] > 0 else "Buy"
                size = abs(self.position[name])
            sent, = sessions[name].market_order(side, size)
            record = dict(order_id=str(len(self.orders)+1), leg=name, side=side, reason={
                reason: True, "gap_bps": None if gap is None else str(round(gap, 4)),
                "prices": {n: str(p) for n, (_, p) in self.last.items()},
                "price_age_us": {n: now-t for n, (t, _) in self.last.items()}},
                timestamp_us=now, size=str(size), fills=[])
            self.orders.append(record)
            self.open[sent.order_id] = record
        self.closing = reason != "spread_opened"

    def on_update(self, sessions, name, order):
        if str(order.status) not in ("Filled", "PartiallyFilled"):
            return
        trade = self.print
        record = self.open[order.order_id]
        buy = record["side"] == "Buy"
        size = D(str(order.execute_size))
        price = D(str(order.execute_price))*(1+self.slip[name] if buy else 1-self.slip[name])
        fee = price*size*self.fee[name]*self.rate[name]
        self.cash += (-1 if buy else 1)*price*size*self.rate[name]-fee
        self.fees += fee
        self.position[name] += size if buy else -size
        self.price[name] = trade.price
        self.max_unhedged = max(self.max_unhedged, abs(self.position["a"]+self.position["b"]))
        self.fill_count += 1
        if self.fill_count > 10000:
            raise ValueError("FILL_LIMIT")
        record["fills"].append(dict(
            trade_id=trade.id, timestamp_us=trade.time, tick_price=str(trade.price),
            tick_size=str(trade.size), tick_side=str(trade.order_side), price=str(price),
            size=str(size), fee=str(fee), cash=str(self.cash), position=str(self.position[name])))
        if str(order.status) == "Filled":
            del self.open[order.order_id]
            if not self.open and self.closing:
                self.completed += 1
                self.entered = None
                self.realized = self.cash-self.capital
        self.mark()

    def mark(self):
        self.equity = self.cash+sum(self.position[n]*self.price[n]*self.rate[n]
                                    for n in NAMES if self.position[n])
        if self.equity <= 0:
            raise ValueError("INSUFFICIENT_SIMULATED_CAPITAL")
        self.peak = max(self.peak, self.equity)
        self.drawdown = max(self.drawdown, (self.peak-self.equity)/self.peak)

    def report(self, end):
        # No print follows the last one, but an open leg stays open until the end.
        if self.position["a"]+self.position["b"]:
            self.unhedged_us += end-self.now
            self.now = end
        return dict(orders=self.orders, completed=self.completed, fees=str(self.fees),
                    net_realized=str(self.realized),
                    unrealized=str(self.equity-self.capital-self.realized),
                    return_ratio=str(self.equity/self.capital-1), max_drawdown=str(self.drawdown),
                    max_unhedged_size=str(self.max_unhedged),
                    unhedged_seconds=str(D(self.unhedged_us)/SECOND),
                    open_size={n: str(p) for n, p in self.position.items()}, pending=bool(self.open))


def replay(plan, markets, expected):
    """markets: name -> (exchange, market). expected: trades each verified archive holds."""
    first, split, stop = periods(plan)
    results = {}
    counts = {name: 0 for name in NAMES}
    for period, begin, end in (("explore", first, split), ("evaluate", split, stop)):
        results[period] = {}
        for variant in ("base", "candidate"):
            real = variant == "candidate"
            agent = SpreadAgent(plan, costs=real)
            Runner().back_test_multi(
                markets=markets, agent=agent, start_time=begin, end_time=end, log_memory=False,
                order_latency_ms=plan["latency_ms"] if real else 1, cap_to_trade_volume=real)
            results[period][variant] = agent.report(end)
        for name in NAMES:
            counts[name] += agent.counts[name]
    if counts != expected:
        raise ValueError("INCOMPLETE_REPLAY")
    return results


@notes_holdout
def analyze_spread(legs: List[Dict[str, str]], start: str, end: str, from_us: int, to_us: int,
                   bucket_us: int = 60000000, quote_rate: str = "1",
                   max_price_age_us: int = 5000000) -> Dict[str, Any]:
    """Compare last trade prices of the same coin on two markets in up to 200 windows, max 24h.
    legs: two of {exchange, symbol, dataset_id}. ratio = price_a / (price_b * quote_rate), where
    quote_rate converts the quote currency of b into that of a. Sampled at each trade while both
    prices are at most max_price_age_us old. Trade prices are not executable quotes: bid/ask
    spread, fees and depth are not included. IDs link to get_ticks. Prices from before from_us
    (within start, max 24h) still count while valid, so low, high and close may name such a trade."""
    errors = pair_errors(legs, quote_rate, {"exchange", "symbol", "dataset_id"})
    # Unlike a plan, a wrong scale is harmless here, so quote_rate may stay at 1.
    errors = [e for e in errors if e != "invalid:quote_rate" or not positive(quote_rate)]
    if errors:
        raise ValueError(errors[0].replace("invalid:quote_rate", "INVALID_QUOTE_RATE"))
    first, stop = interval(start, end)
    if not first <= from_us < to_us <= stop or to_us-from_us > 86400*SECOND:
        raise ValueError("EXPECTED_WINDOW_WITHIN_DATASET_MAX_24H")
    if bucket_us <= 0 or to_us-from_us > 200*bucket_us:
        raise ValueError("EXPECTED_1_TO_200_BUCKETS")
    if max_price_age_us <= 0:
        raise ValueError("INVALID_PRICE_AGE")

    # Prices still valid at from_us come from before it.
    seed = max(first, from_us-min(max_price_age_us, 86400*SECOND))

    def tape(name, leg):
        for t, price, _, _, trade_id in ticks(leg["symbol"], start, end, leg["dataset_id"], full=True,
                                              window=(seed, to_us), exchange=leg["exchange"]):
            yield t, name, price, trade_id

    rate = float(quote_rate)
    last = {}
    used_from = dict.fromkeys(NAMES, from_us)
    rows = {}
    for t, name, price, trade_id in merge(*(tape(n, leg) for n, leg in zip(NAMES, legs)),
                                          key=lambda r: r[:2]):
        if t < from_us:
            last[name] = (t, price, trade_id)
            continue
        begin = from_us+(t-from_us)//bucket_us*bucket_us
        row = rows.setdefault(begin, dict(from_us=begin, to_us=min(begin+bucket_us, to_us),
                                          trades=dict(a=0, b=0), samples=0, total=0.0))
        row["trades"][name] += 1
        last[name] = (t, price, trade_id)
        if len(last) < 2 or any(t-x[0] > max_price_age_us for x in last.values()):
            continue
        ratio = last["a"][1]/(last["b"][1]*rate)
        used_from = {n: min(used_from[n], last[n][0]) for n in NAMES}
        point = dict(ratio=ratio, timestamp_us=t, trade_ids={n: last[n][2] for n in NAMES})
        row["samples"] += 1
        row["total"] += ratio
        if "low" not in row or ratio < row["low"]["ratio"]:
            row["low"] = point
        if "high" not in row or ratio > row["high"]["ratio"]:
            row["high"] = point
        row["close"] = point
    items = []
    for row in rows.values():
        total = row.pop("total")
        row["mean_ratio"] = str(total/row["samples"]) if row["samples"] else None
        for key in ("low", "high", "close"):
            row[key] = dict(row[key], ratio=str(row[key]["ratio"])) if key in row else None
        items.append(row)
    return dict(schema_version=1, legs=legs, quote_rate=quote_rate,
                max_price_age_us=max_price_age_us, items=items,
                _used_from=[used_from[n] for n in NAMES])  # notes_holdout takes it out
