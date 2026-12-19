"""Tick level evidence and trade flow, never reconstructed from candles."""
from typing import Any, Dict
from decimal import Decimal
from itertools import islice
from typing import Optional

from .history import interval, ticks


def events(symbol, start, end, dataset_id, from_us, to_us, after_id=None):
    first, stop = interval(start, end)
    if not first <= from_us < to_us <= stop or to_us-from_us > 86400_000000:
        raise ValueError("EXPECTED_WINDOW_WITHIN_DATASET_MAX_24H")
    cursor = int(after_id) if after_id is not None else -1
    for t, price, size, side, trade_id in ticks(
            symbol, start, end, dataset_id, full=True, window=(from_us, to_us)):
        if t >= to_us:
            break
        if t >= from_us and int(trade_id) > cursor:
            yield dict(timestamp_us=t, trade_id=trade_id, side=side,
                       price=str(price), size=str(size))


def get_ticks(symbol: str, start: str, end: str, dataset_id: str, from_us: int, to_us: int,
              after_id: Optional[str] = None, limit: int = 50, side: Optional[str] = None,
              min_size: str = "0") -> Dict[str, Any]:
    """Actual Binance spot prints [from_us,to_us), max 24h. Resume with next_after_id.
    Use get_data_coverage ISO dates and dataset_id. Size is in base currency."""
    minimum = Decimal(min_size)
    if (not minimum.is_finite() or minimum < 0 or side not in (None, "Buy", "Sell")
            or not 1 <= limit <= 200):
        raise ValueError("INVALID_FILTER")
    stream = events(symbol, start, end, dataset_id, from_us, to_us, after_id)
    matches = (r for r in stream if (side is None or r["side"] == side)
               and Decimal(r["size"]) >= minimum)
    rows = list(islice(matches, limit+1))
    return dict(schema_version=1, dataset_id=dataset_id, symbol=symbol,
                items=rows[:limit], next_after_id=rows[limit-1]["trade_id"] if len(rows)>limit else None)


def analyze_tick_flow(symbol: str, start: str, end: str, dataset_id: str,
                      from_us: int, to_us: int, bucket_us: int = 1000000) -> Dict[str, Any]:
    """Aggregate every print into up to 200 windows from from_us. Signed volume is
    Buy minus Sell. CVD starts at zero. Empty buckets omitted. IDs link to get_ticks."""
    if bucket_us <= 0 or to_us-from_us > 200*bucket_us:
        raise ValueError("EXPECTED_1_TO_200_BUCKETS")
    from itertools import groupby
    stream = events(symbol, start, end, dataset_id, from_us, to_us)
    rows = []
    cvd = Decimal(0)
    for index, group in groupby(stream, lambda r: (r["timestamp_us"]-from_us)//bucket_us):
        buy = sell = value = Decimal(0)
        count = streak = longest = 0
        previous = largest = None
        for trade in group:
            if not count:
                first = trade["trade_id"]
            count += 1
            qty = Decimal(trade["size"])
            value += qty * Decimal(trade["price"])
            if trade["side"] == "Buy":
                buy += qty
            else:
                sell += qty
            streak = streak+1 if trade["side"] == previous else 1
            previous = trade["side"]
            longest = max(longest, streak)
            if largest is None or qty > Decimal(largest["size"]):
                largest = trade
        cvd += buy-sell
        begin = from_us + index*bucket_us
        rows.append(dict(from_us=begin, to_us=min(to_us,begin+bucket_us), count=count,
                         first_id=first, last_id=trade["trade_id"], largest=largest,
                         buy_volume=str(buy), sell_volume=str(sell), delta=str(buy-sell),
                         cvd=str(cvd), vwap=str(value/(buy+sell)), longest_same_side=longest))
    return dict(schema_version=1, dataset_id=dataset_id, symbol=symbol,
                volume_unit=symbol.split("/")[0], items=rows)


def get_tick_bars(symbol: str, start: str, end: str, dataset_id: str, from_us: int,
                  to_us: int, ticks_per_bar: int = 100, after_id: Optional[str] = None,
                  limit: int = 50) -> Dict[str, Any]:
    """Group consecutive real trades by COUNT, not elapsed time. Reports duration,
    OHLC, volume, signed volume and actual boundary IDs. Last bar may be incomplete."""
    if not 1 <= ticks_per_bar <= 10000 or not 1 <= limit <= 200:
        raise ValueError("INVALID_TICK_BAR_SIZE")
    stream = events(symbol, start, end, dataset_id, from_us, to_us, after_id)
    rows = []
    for _ in range(limit):
        trades = list(islice(stream, ticks_per_bar))
        if not trades:
            break
        first, last = trades[0], trades[-1]
        prices = [Decimal(t["price"]) for t in trades]
        sizes = [Decimal(t["size"]) for t in trades]
        delta = sum(q if t["side"]=="Buy" else -q for t,q in zip(trades,sizes))
        rows.append(dict(first_id=first["trade_id"], last_id=last["trade_id"],
                         first_us=first["timestamp_us"], last_us=last["timestamp_us"],
                         duration_us=last["timestamp_us"]-first["timestamp_us"],
                         count=len(trades), complete=len(trades)==ticks_per_bar,
                         open=first["price"], close=last["price"], high=str(max(prices)),
                         low=str(min(prices)), volume=str(sum(sizes)), delta=str(delta)))
    return dict(schema_version=1, dataset_id=dataset_id, symbol=symbol, items=rows,
                next_after_id=rows[-1]["last_id"] if next(stream,None) else None)
