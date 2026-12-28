"""Tick level evidence and trade flow, never reconstructed from candles."""
from typing import Any, Dict
from decimal import Decimal, InvalidOperation
from itertools import islice
from typing import Optional

from .history import interval, notes_holdout, ticks


def events(symbol, start, end, dataset_id, from_us, to_us, after_id=None, exchange="binance"):
    first, stop = interval(start, end)
    if not first <= from_us < to_us <= stop or to_us-from_us > 86400_000000:
        raise ValueError("EXPECTED_WINDOW_WITHIN_DATASET_MAX_24H")
    cursor = int(after_id) if exchange == "binance" and after_id is not None else -1
    waiting = exchange != "binance" and after_id is not None
    for t, price, size, side, trade_id in ticks(
            symbol, start, end, dataset_id, full=True, window=(from_us, to_us), exchange=exchange):
        if t >= to_us:
            break
        if waiting:
            waiting = trade_id != after_id
            continue
        if exchange != "binance" or int(trade_id) > cursor:
            yield dict(timestamp_us=t, trade_id=trade_id, side=side,
                       price=str(price), size=str(size))
    if waiting:
        raise ValueError("INVALID_CURSOR")


@notes_holdout
def get_ticks(symbol: str, start: str, end: str, dataset_id: str, from_us: int, to_us: int,
              after_id: Optional[str] = None, limit: int = 50, side: Optional[str] = None,
              min_size: str = "0", exchange: str = "binance") -> Dict[str, Any]:
    """Actual exchange prints [from_us,to_us), max 24h. Resume with next_after_id.
    Use get_data_coverage ISO dates and dataset_id. Size is in base currency."""
    minimum = Decimal(min_size)
    if (not minimum.is_finite() or minimum < 0 or side not in (None, "Buy", "Sell")
            or not 1 <= limit <= 200):
        raise ValueError("INVALID_FILTER")
    stream = events(symbol, start, end, dataset_id, from_us, to_us, after_id, exchange)
    matches = (r for r in stream if (side is None or r["side"] == side)
               and Decimal(r["size"]) >= minimum)
    rows = list(islice(matches, limit+1))
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol,
                items=rows[:limit], next_after_id=rows[limit-1]["trade_id"] if len(rows)>limit else None)


@notes_holdout
def analyze_tick_flow(symbol: str, start: str, end: str, dataset_id: str,
                      from_us: int, to_us: int, bucket_us: int = 1000000, exchange: str = "binance") -> Dict[str, Any]:
    """Aggregate every print into up to 200 windows from from_us. Signed volume is
    Buy minus Sell. CVD starts at zero. Empty buckets omitted. IDs link to get_ticks."""
    if bucket_us <= 0 or to_us-from_us > 200*bucket_us:
        raise ValueError("EXPECTED_1_TO_200_BUCKETS")
    from itertools import groupby
    stream = events(symbol, start, end, dataset_id, from_us, to_us, exchange=exchange)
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
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol,
                volume_unit=symbol.split("/")[0], items=rows)


@notes_holdout
def get_tick_bars(symbol: str, start: str, end: str, dataset_id: str, from_us: int,
                  to_us: int, ticks_per_bar: int = 100, after_id: Optional[str] = None,
                  limit: int = 50, exchange: str = "binance") -> Dict[str, Any]:
    """Group consecutive real trades by COUNT, not elapsed time. Reports duration,
    OHLC, volume, signed volume and actual boundary IDs. Last bar may be incomplete."""
    if not 1 <= ticks_per_bar <= 10000 or not 1 <= limit <= 200:
        raise ValueError("INVALID_TICK_BAR_SIZE")
    stream = events(symbol, start, end, dataset_id, from_us, to_us, after_id, exchange)
    return _activity_bars(stream, symbol, dataset_id, exchange, limit, count_target=ticks_per_bar)


@notes_holdout
def get_volume_bars(symbol: str, start: str, end: str, dataset_id: str, from_us: int,
                    to_us: int, volume: str, after_id: Optional[str] = None,
                    limit: int = 50, exchange: str = "binance") -> Dict[str, Any]:
    """OHLC by traded base volume (decimal string), max 24h. Keep crossing prints
    whole, then reset volume. Resume with next_after_id. Delta is Buy minus Sell."""
    try:
        target = Decimal(volume)
    except InvalidOperation:
        raise ValueError("INVALID_VOLUME") from None
    if not target.is_finite() or target <= 0 or not 1 <= limit <= 200:
        raise ValueError("INVALID_VOLUME_OR_LIMIT")
    stream = events(symbol, start, end, dataset_id, from_us, to_us, after_id, exchange)
    result = _activity_bars(stream, symbol, dataset_id, exchange, limit, volume_target=target)
    return dict(**result, volume_target=volume, volume_unit=symbol.split("/")[0])


def _activity_bars(stream, symbol, dataset_id, exchange, limit, count_target=None, volume_target=None):
    rows = []
    for _ in range(limit):
        volume = delta = Decimal(0)
        count = 0
        complete = False
        for trade in stream:
            price = Decimal(trade["price"])
            size = Decimal(trade["size"])
            if not count:
                first = trade
                high = low = price
            count += 1
            high = max(high, price)
            low = min(low, price)
            volume += size
            delta += size if trade["side"] == "Buy" else -size
            if count == count_target or (volume_target is not None and volume >= volume_target):
                complete = True
                break
        if not count:
            break
        rows.append(dict(first_id=first["trade_id"], last_id=trade["trade_id"],
                         first_us=first["timestamp_us"], last_us=trade["timestamp_us"],
                         duration_us=trade["timestamp_us"]-first["timestamp_us"],
                         count=count, complete=complete, open=first["price"], close=trade["price"],
                         high=str(high), low=str(low), volume=str(volume), delta=str(delta)))
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol, items=rows,
                next_after_id=rows[-1]["last_id"] if next(stream, None) else None)


@notes_holdout
def get_trade_context(symbol: str, start: str, end: str, dataset_id: str,
                      trade_id: str, before: int = 10, after: int = 10, exchange: str = "binance") -> Dict[str, Any]:
    """Look up an actual exchange trade ID and nearby prints across UTC days.
    Up to 200 trades including the selected print. Context clips at dataset edges."""
    if min(before, after) < 0 or before + after >= 200:
        raise ValueError("INVALID_CONTEXT_SIZE")
    if not trade_id or len(trade_id) > 128:
        raise ValueError("INVALID_TRADE_ID")
    stream = ticks(symbol, start, end, dataset_id, full=True, exchange=exchange,
                   context=(trade_id, before, after))
    items = []
    selected = None
    for t, price, size, side, tid in stream:
        if tid == trade_id:
            selected = len(items)
        items.append(dict(timestamp_us=t, trade_id=tid, side=side,
                          price=str(price), size=str(size)))
    if selected is None:
        raise ValueError("NOT_FOUND")
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol,
                selected_index=selected, items=items)
