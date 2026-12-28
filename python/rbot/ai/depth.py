"""Fixed statistics of one recorded order book. Read only."""
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional
import json

import numpy as np

from rbot import runs
from .boards import _find
from .history import market_id

BANDS = (1, 2, 5, 10, 25, 50, 100, 200, 500)  # bp from the middle price
SERIES_BP = 10
MAX_ROWS = 200
MAX_SIZES = 10
SECOND = 1_000_000
MEANING = dict(
    bp="1 bp is 0.01%. Distances are measured from the middle of the best bid and ask.",
    weights="Medians and shares count time, not updates. p10 of a depth is the level it stayed above 90% of the time.",
    book_updates="How many updates came in the period. Between two of them the last book counts. With few updates a "
                 "second, as on Hyperliquid, the real book moved unseen.",
    depth="Size resting within that distance. 0 means no orders. null means the exchange never told that part of the "
          "book; known_share is the share of time it did. The median and p10 cover only that time.",
    reach="How far from the middle price the book is known. null means to its very end; see whole_side_known_share.",
    imbalance="(bid - ask) / (bid + ask) of the depth: 1 is only bids, -1 only asks, 0 both the same. "
              "null means a side is not known or both are empty.",
    impact="Average price of a market order that size against the middle price, half the spread included, fees "
           "not. filled_share is the share of time the known book could fill it. null means it could not at that "
           "quantile.",
    limits="One short recording of displayed orders. It cannot show hidden orders, queue positions, the reaction to "
           "your own order, or other days. Do not use it to judge a strategy or as proof that an order would fill.")


def _moment(time):
    """With the microseconds, if there are any, so that a result says exactly what it covers."""
    return (datetime(1970, 1, 1) + timedelta(microseconds=time)).isoformat() + "Z"


def _time(text, default):
    if text is None:
        return default
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return round(moment.timestamp() * SECOND)
    except (AttributeError, ValueError, OverflowError):
        raise ValueError("INVALID_PERIOD") from None


def _tables(folder, meta, name, columns):
    """The rows of a table with the same number of decimals everywhere, and that number."""
    import polars as pl
    if meta["status"] == "complete":
        files, scales = [folder / (name + ".parquet")], [meta["scale"]]
    else:  # The recorder was killed. meta.json lists the parts that are whole.
        scales = meta["parts"]
        files = [folder / ("%s-%05d.parquet" % (name, number)) for number in range(len(scales))]
    if not files:
        raise ValueError("CAPTURE_IS_EMPTY")
    scale = {key: max(s[key] for s in scales) for key in ("price", "size")}
    frames = []
    for path, own in zip(files, scales):
        factors = dict(size=10 ** (scale["size"] - own["size"]))
        factors.update(dict.fromkeys(("price", "bid_to", "ask_to"), 10 ** (scale["price"] - own["price"])))
        frames.append(pl.scan_parquet(path).select(
            [pl.col(c) * factors[c] if c in factors else pl.col(c) for c in columns]))
    return pl.concat(frames), scale


class _Side:
    """One side of the book as an array over all prices that ever occur, sorted by price."""

    def __init__(self, prices, bids):
        self.prices = prices
        self.sizes = np.zeros(len(prices), dtype=np.int64)
        self.bids = bids
        self.best = None  # index

    def clear(self):
        self.sizes[:] = 0
        self.best = None

    def set(self, index, sizes):
        self.sizes[index] = sizes
        live = index[sizes > 0]
        if len(live):
            new = int(live.max() if self.bids else live.min())
            if self.best is None or (new > self.best if self.bids else new < self.best):
                self.best = new
        if self.best is None or self.sizes[self.best]:
            return
        # The best level is gone. Look for the next one, first close by.
        step = 256
        while True:
            part = (self.sizes[max(0, self.best - step):self.best] if self.bids
                    else self.sizes[self.best + 1:self.best + 1 + step])
            left = np.flatnonzero(part)
            if len(left):
                self.best = (self.best - len(part) + int(left[-1]) if self.bids else self.best + 1 + int(left[0]))
                return
            if len(part) < step:
                self.best = None
                return
            step *= 16

    def outward(self, count):
        """Prices and sizes of the first `count` places from the best one."""
        cut = (slice(self.best, None if self.best < count else self.best - count, -1) if self.bids
               else slice(self.best, self.best + count))
        return self.prices[cut], self.sizes[cut]

    def places(self, limits):
        """How many places from the best one are not beyond each price."""
        if self.bids:
            count = self.best + 1 - np.searchsorted(self.prices, limits, side="left")
        else:
            count = np.searchsorted(self.prices, limits, side="right") - self.best
        return np.maximum(count, 0)

    def depth(self, limits):
        count = self.places(limits)
        total = np.concatenate(([0], np.cumsum(self.outward(int(count.max()))[1])))
        return total[count]

    def average(self, wanted, edge):
        """Average price for each size of `wanted`, inf if the known levels are not enough."""
        known = int(self.places(np.array([edge]))[0]) if edge is not None else len(self.prices)
        count = min(1024, known)
        while True:
            prices, sizes = self.outward(count) if count else (self.prices[:0], self.sizes[:0])
            total = np.cumsum(sizes)
            if count >= known or total[-1] >= wanted.max():
                break
            count = min(count * 8, known)
        if not len(total):
            return np.full(len(wanted), np.inf)
        cost = np.cumsum(sizes * prices.astype(np.float64))
        last = np.searchsorted(total, wanted, side="left")
        filled = last < len(total)
        last = np.minimum(last, len(total) - 1)
        before = last - 1
        rest = wanted - np.where(last > 0, total[before], 0)
        paid = np.where(last > 0, cost[before], 0) + rest * prices[last]
        return np.where(filled, paid / wanted, np.inf)


def _quantiles(values, weights, points):
    """Weighted by time. NaN is left out. None where nothing or only inf is left."""
    use = ~np.isnan(values) & (weights > 0)
    values, weights = values[use], weights[use]
    if not len(values):
        return [None] * len(points)
    order = np.argsort(values, kind="stable")
    values, reached = values[order], np.cumsum(weights[order])
    found = [values[min(int(np.searchsorted(reached, p * reached[-1], side="left")), len(values) - 1)] for p in points]
    return [float(v) if np.isfinite(v) else None for v in found]


def _share(part, whole):
    return round(float(part) / float(whole), 4) if whole else 0.0


def _bp(value):
    return None if value is None else round(value, 3)


def _states(rows, ranges, gaps, begin, until, wanted):
    """What the book looked like, and from when until when."""
    recv, seq, snapshot, side, price, size = (rows[c].to_numpy() for c in
                                              ("recv_time", "seq", "snapshot", "side", "price", "size"))
    sides, index = [], np.zeros(len(price), dtype=np.int64)
    for number in (0, 1):
        mask = side == number
        prices, own = np.unique(price[mask], return_inverse=True)
        index[mask] = own
        sides.append(_Side(prices, number == 0))
    first = np.concatenate(([0], np.flatnonzero(np.diff(seq)) + 1, [len(seq)]))
    known_from = ranges["seq"].to_list()
    known = list(zip(ranges["bid_to"].to_list(), ranges["ask_to"].to_list()))
    lost = sorted(gap[0] for gap in gaps)
    bands = np.array(BANDS, dtype=np.int64)
    states, one_sided = [], 0
    for number in range(len(first) - 1):
        a, b = int(first[number]), int(first[number + 1])
        if snapshot[a]:
            for book in sides:
                book.clear()
        for which, book in enumerate(sides):
            mine = np.flatnonzero(side[a:b] == which) + a
            if len(mine):
                book.set(index[mine], size[mine])
        start = max(int(recv[a]), begin)
        end = min(int(recv[b]) if b < len(recv) else until, until)
        gap = bisect_left(lost, int(recv[a]))
        if gap < len(lost):
            end = min(end, lost[gap])
        if end <= start:
            continue
        bids, asks = sides
        if bids.best is None or asks.best is None or bids.prices[bids.best] >= asks.prices[asks.best]:
            one_sided += end - start
            continue
        edge = known[bisect_left(known_from, int(seq[a]) + 1) - 1]
        bid, ask = int(bids.prices[bids.best]), int(asks.prices[asks.best])
        twice = bid + ask  # The middle price can have half a step, so all limits use its double.
        limits = (-(-twice * (10000 - bands) // 20000), twice * (10000 + bands) // 20000)
        middle = twice / 2
        depth, reach, impact = [], [], []
        for book, limit, to, sign in zip(sides, limits, edge, (-1, 1)):
            total = book.depth(limit).astype(np.float64)
            if to is None:
                reach.append(np.inf)
            else:
                total[limit * sign > to * sign] = np.nan
                reach.append(max(0.0, (to - middle) * sign / middle * 10000))
            depth.append(total)
            if len(wanted):
                average = book.average(wanted, to)
                # Not enough orders is the highest cost, for buying and for selling.
                impact.append(np.where(np.isinf(average), np.inf, (average - middle) * sign / middle * 10000))
        states.append((start, end, middle, (ask - bid) / middle * 10000, reach, depth, impact))
    return states, one_sided


def analyze_board(capture_id: str, start: Optional[str] = None, end: Optional[str] = None,
                  order_sizes: Optional[List[float]] = None, interval_sec: int = 60) -> Dict[str, Any]:
    """Measure a recorded order book: spread, depth and imbalance by distance from the middle price,
    the cost of market orders of order_sizes (in the base currency, up to 10), and a series with one row
    per interval_sec (up to 200 rows). Get capture_id from list_board_captures. start and end are UTC
    times like 2026-12-28T03:21:08Z inside the capture; leave them out for all of it. null means
    unknown, not zero; the result explains its fields under meaning. One short recording: not for
    judging a strategy."""
    row = _find(capture_id)
    if row["status"] in ("recording", "unreadable"):
        raise ValueError("CAPTURE_IS_" + row["status"].upper())
    sizes = [] if order_sizes is None else order_sizes
    if (not isinstance(sizes, list) or len(sizes) > MAX_SIZES
            or any(type(s) not in (int, float) or not 0 < s < 1e15 for s in sizes)):
        raise ValueError("INVALID_ORDER_SIZES")
    if type(interval_sec) is not int or not 1 <= interval_sec <= 3600:
        raise ValueError("INVALID_INTERVAL")
    import polars as pl
    folder = Path(row["path"])
    meta = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
    rows, scale = _tables(folder, meta, "board", ["recv_time", "seq", "snapshot", "side", "price", "size"])
    ranges, _ = _tables(folder, meta, "ranges", ["seq", "bid_to", "ask_to"])
    trades, _ = _tables(folder, meta, "trades", ["recv_time", "side", "size"])
    # A killed recorder saved all tables together, so the book had not changed until the last row of any.
    finish = meta["ended"] or 1 + max([meta["started"]] + [
        table.select(pl.col("recv_time").max()).collect().item() or 0 for table in (rows, trades)])
    begin, until = _time(start, meta["started"]), _time(end, finish)
    begin, until = max(begin, meta["started"]), min(until, finish)
    if begin >= until:
        raise ValueError("INVALID_PERIOD")
    if until - begin > interval_sec * SECOND * MAX_ROWS:
        raise ValueError("INTERVAL_TOO_SHORT")
    gaps = [(gap["start"], gap["end"] or finish) for gap in meta["gaps"]]

    # Begin with the last full book before the period. The later ones repeat what the changes
    # already gave, except those after a gap.
    full = rows.filter(pl.col("snapshot") & (pl.col("recv_time") < until)).group_by("seq").agg(
        pl.col("recv_time").first()).sort("seq").collect()
    earlier = full.filter(pl.col("recv_time") <= begin)
    first = (earlier["seq"][-1] if len(earlier) else full["seq"][0]) if len(full) else 0
    used_from = earlier["recv_time"][-1] if len(earlier) else begin
    needed = [first] + full.filter(pl.col("recv_time").is_in([gap[1] for gap in gaps]))["seq"].to_list()
    rows = rows.filter((pl.col("seq") >= first) & (pl.col("recv_time") < until)
                       & (~pl.col("snapshot") | pl.col("seq").is_in(needed))).collect()
    unit = 10 ** scale["size"]
    # As decimals: 0.07 * 100 is more than 7 as floats, and more than a book that holds 7.
    wanted = np.array([float(Decimal(str(size)) * unit) for size in sizes], dtype=np.float64)
    states, one_sided = _states(rows, ranges.collect(), gaps, begin, until, wanted) if len(rows) else ([], 0)

    opened, closed, middle, spread = (np.array([s[i] for s in states], dtype=np.float64) for i in range(4))
    weight = closed - opened
    reach = np.array([s[4] for s in states], dtype=np.float64).reshape(-1, 2)
    depth = np.array([s[5] for s in states], dtype=np.float64).reshape(-1, 2, len(BANDS))
    impact = np.array([s[6] for s in states], dtype=np.float64).reshape(-1, 2, len(sizes)) if sizes else None
    total = depth.sum(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        tilt = np.where(total > 0, (depth[:, 0] - depth[:, 1]) / total, np.nan)

    def quantity(value):
        return None if value is None else round(value / unit, scale["size"])

    def reach_of(which):
        low, mid, high = _quantiles(reach[:, which], weight, (0, .5, 1))
        return dict(min=_bp(low), median=_bp(mid), max=_bp(high),
                    whole_side_known_share=_share(weight[np.isinf(reach[:, which])].sum(), weight.sum()))

    def depth_of(which, band):
        values = depth[:, which, band]
        low, mid = _quantiles(values, weight, (.1, .5))
        return dict(median=quantity(mid), p10=quantity(low),
                    known_share=_share(weight[~np.isnan(values)].sum(), weight.sum()))

    def impact_of(which, number):
        values = impact[:, which, number]
        mid, high = _quantiles(values, weight, (.5, .9))
        return dict(median_bp=_bp(mid), p90_bp=_bp(high),
                    filled_share=_share(weight[np.isfinite(values)].sum(), weight.sum()))

    def tilt_of(band):
        low, mid, high = _quantiles(tilt[:, band], weight, (.1, .5, .9))
        return dict(median=_bp(mid), p10=_bp(low), p90=_bp(high))

    tape = trades.filter((pl.col("recv_time") >= begin) & (pl.col("recv_time") < until)).with_columns(
        slot=(pl.col("recv_time") - begin) // (interval_sec * SECOND)).group_by("slot", "side").agg(
        pl.len().alias("count"), pl.col("size").sum()).collect().to_dicts()

    def traded(slot=None):
        use = [t for t in tape if slot is None or t["slot"] == slot]
        return dict(trades=sum(t["count"] for t in use),
                    bought=quantity(sum(t["size"] for t in use if t["side"] == 0)),
                    sold=quantity(sum(t["size"] for t in use if t["side"] == 1)))

    near = BANDS.index(SERIES_BP)
    series = []
    for slot, left in enumerate(range(begin, until, interval_sec * SECOND)):
        right = min(left + interval_sec * SECOND, until)
        inside = np.clip(np.minimum(closed, right) - np.maximum(opened, left), 0, None)
        last = np.flatnonzero(inside)
        item = dict(start=_moment(left), seconds=round((right - left) / SECOND, 1),
                    book_share=_share(inside.sum(), right - left),
                    middle=round(middle[last[-1]] / 10 ** scale["price"], scale["price"] + 1) if len(last) else None,
                    spread_bp=_bp(_quantiles(spread, inside, (.5,))[0]))
        for which, name in enumerate(("bid", "ask")):
            item["%s_within_%dbp" % (name, SERIES_BP)] = quantity(_quantiles(depth[:, which, near], inside, (.5,))[0])
        series.append(dict(item, **traded(slot)))

    lost = [(max(a, begin), min(b, until)) for a, b in gaps if a < until and b > begin]
    narrow = _quantiles(spread, weight, (.5, .9, .99))
    result = dict(
        schema_version=1, capture={k: row[k] for k in ("capture_id", "exchange", "symbol", "status", "feed", "note")},
        start=_moment(begin), end=_moment(until), size_currency=row["symbol"].split("/")[0],
        coverage=dict(seconds=round((until - begin) / SECOND, 1), book_share=_share(weight.sum(), until - begin),
                      book_updates=rows.filter(pl.col("recv_time") >= begin)["seq"].n_unique(), gaps=len(lost),
                      gap_seconds=round(sum(b - a for a, b in lost) / SECOND, 1),
                      one_sided_seconds=round(one_sided / SECOND, 1)),
        spread_bp=dict(zip(("median", "p90", "p99"), map(_bp, narrow))),
        reach_bp=dict(bid=reach_of(0), ask=reach_of(1)),
        depth=[dict(within_bp=band, bid=depth_of(0, i), ask=depth_of(1, i), imbalance=tilt_of(i))
               for i, band in enumerate(BANDS)],
        impact=[dict(size=s, buy=impact_of(1, i), sell=impact_of(0, i)) for i, s in enumerate(sizes)],
        traded=traded(), series=series, meaning=MEANING)
    held = runs.holdout_notes([market_id(row["exchange"], row["symbol"])], used_from, until)
    return dict(result, held_back_by_study=held) if held else result
