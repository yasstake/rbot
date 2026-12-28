"""Aggregate verified trades with Polars. Requests name fixed groups and metrics, never code or SQL."""
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional
import hashlib
import re
import warnings

from . import page
from .history import DAY, _dataset, _frames, _span, archive, exact, notes_holdout

GROUPS = ("time", "date", "hour", "weekday", "weekend", "side", "price_bin", "size_bin")
# Offsets instead of a time zone database, which Windows lacks.
ZONES = {"UTC": 0, "Asia/Tokyo": 9*3600_000000}
MAX_GROUPS = 1_000_000
MAX_VALUES = 20_000_000
# metric: names of the per-day parts it is built from
METRICS = dict(
    count=["n"], volume=["volume"], buy_volume=["buy"], sell_volume=["volume", "buy"], delta=["volume", "buy"],
    buy_ratio=["volume", "buy"], notional=["notional"], vwap=["notional", "volume"],
    open=["open"], high=["high"], low=["low"], close=["close"], first_us=["first_us"], last_us=["last_us"],
    max_size=["max_size"], mean_size=["n", "size_mean"], std_size=["n", "size_mean", "size_var"],
    mean_price=["n", "price_mean"], std_price=["n", "price_mean", "price_var"])
PERCENTILE = re.compile(r"(size|price)_p([1-9][0-9]?)", re.ASCII)


def scan_trades(symbol: str, start: str, end: str, dataset_id: Optional[str] = None, exchange: str = "binance"):
    """Verified trades as a Polars LazyFrame, for your own analysis in Python.

    start and end are UTC dates, both included. Columns: timestamp (UTC microseconds), order_side
    (Buy or Sell, the taker side), price, size (base currency) and id, in the exchange's order.
    Every file is checked against its index when this is called; the frame reads the files later,
    so do not change them in between. Pass the dataset_id of get_data_coverage to make sure that
    the data is the same as in an earlier analysis. Raises ValueError INCOMPLETE_DATA when a day is
    missing or not verified, and STALE_DATASET when the data changed. Warns when a study holds back
    some of these days. Never downloads."""
    import polars as pl
    from .history import get_data_coverage
    if dataset_id is None:
        dataset_id = get_data_coverage(symbol, start, end, exchange)["dataset_id"]
    info = _dataset(symbol, start, end, dataset_id, exchange)
    for note in info.get("held_back_by_study", []):
        warnings.warn(note["message"], stacklevel=2)
    folder, name = archive(symbol, exchange)
    frames = []
    for row in info["days"]:
        path = folder / (name + "-" + row["date"] + ".parquet")
        digest = hashlib.sha256()
        with path.open("rb") as file:
            for block in iter(lambda: file.read(1 << 20), b""):
                digest.update(block)
        if digest.hexdigest() != row["sha256"]:
            raise ValueError("STALE_DATASET")
        frames.append(pl.scan_parquet(path).select(
            pl.col("timestamp").cast(pl.Int64), pl.col("order_side").cast(pl.String),
            pl.col("price").cast(pl.Float64), pl.col("size").cast(pl.Float64), pl.col("id").cast(pl.String)))
    return pl.concat(frames)


def _number(value, positive=False):
    try:
        number = Decimal(value)
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("INVALID_NUMBER") from None
    if not number.is_finite() or number < 0 or positive and not number:
        raise ValueError("INVALID_NUMBER")
    return number


def _text(value):
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    return str(value) if isinstance(value, float) else value


@notes_holdout
def query_trades(symbol: str, start: str, end: str, dataset_id: str,
                 group_by: Optional[List[str]] = None, metrics: Optional[List[str]] = None,
                 from_us: Optional[int] = None, to_us: Optional[int] = None,
                 interval_us: Optional[int] = None, price_step: Optional[str] = None,
                 size_edges: Optional[List[str]] = None, timezone_name: str = "UTC",
                 side: Optional[str] = None, min_size: Optional[str] = None, max_size: Optional[str] = None,
                 min_price: Optional[str] = None, max_price: Optional[str] = None,
                 hours: Optional[List[int]] = None, weekdays: Optional[List[int]] = None,
                 sort_by: Optional[str] = None, descending: bool = False,
                 offset: int = 0, limit: int = 50, exchange: str = "binance") -> Dict[str, Any]:
    """Filter, group and aggregate every trade of the dataset in one call. Use this before paging raw trades.
    group_by (any combination, none = one total): time (needs interval_us, anchored at from_us), date, hour,
    weekday (0=Monday), weekend, side, price_bin (needs price_step), size_bin (needs size_edges, ascending).
    metrics: count, volume, buy_volume, sell_volume, delta (buy-sell), buy_ratio (0-1), notional, vwap, open,
    high, low, close, first_us, last_us, mean_size, std_size, max_size, mean_price, std_price, and percentiles
    size_p1..size_p99, price_p1..price_p99 (nearest rank, p50 = median).
    Filters: side Buy or Sell (taker), min_* inclusive, max_* exclusive, hours, weekdays. Decimal strings.
    timezone_name (UTC or Asia/Tokyo) applies to date, hour, weekday, weekend and their filters.
    Rows are sorted by group, or by sort_by (a requested group or metric). Resume with next_offset.
    Volumes are exact sums in base currency; std is of the population. Groups without trades are omitted."""
    group_by = [] if group_by is None else group_by
    metrics = ["count", "volume", "buy_volume", "sell_volume", "vwap"] if metrics is None else metrics
    page([], offset, limit)
    if len(set(group_by)) != len(group_by) or any(g not in GROUPS for g in group_by):
        raise ValueError("INVALID_GROUP")
    if not metrics or len(set(metrics)) != len(metrics) or any(
            m not in METRICS and not PERCENTILE.fullmatch(m) for m in metrics):
        raise ValueError("INVALID_METRIC")
    if sort_by is not None and sort_by not in [*group_by, *metrics]:
        raise ValueError("INVALID_SORT")
    if timezone_name not in ZONES:
        raise ValueError("INVALID_TIMEZONE")
    # An option that its group does not use would be ignored silently.
    for name, option in (("time", interval_us), ("price_bin", price_step), ("size_bin", size_edges)):
        if (name in group_by) != (option is not None):
            raise ValueError("GROUP_AND_OPTION_MUST_MATCH")
    if interval_us is not None and (type(interval_us) is not int or interval_us <= 0):
        raise ValueError("INVALID_INTERVAL")
    if side not in (None, "Buy", "Sell"):
        raise ValueError("INVALID_FILTER")
    for values, top in ((hours, 24), (weekdays, 7)):
        if values is not None and (not values or any(type(v) is not int or not 0 <= v < top for v in values)):
            raise ValueError("INVALID_FILTER")
    step = None if price_step is None else _number(price_step, True)
    edges = [] if size_edges is None else [_number(v, True) for v in size_edges]
    if size_edges is not None and not (1 <= len(edges) <= 50 and all(a < b for a, b in zip(edges, edges[1:]))):
        raise ValueError("INVALID_SIZE_EDGES")
    bounds = [None if v is None else float(_number(v)) for v in (min_size, max_size, min_price, max_price)]
    first, begin, until = _span(start, end, from_us, to_us)

    import polars as pl
    info = _dataset(symbol, start, end, dataset_id, exchange)
    col = pl.col
    local = col("timestamp") + ZONES[timezone_name]
    hour = local // 3600_000000 % 24
    # 1970-01-01 was a Thursday.
    weekday = (local // DAY + 3) % 7
    keys = dict(date=local // DAY, hour=hour, weekday=weekday, weekend=weekday >= 5, side=col("order_side"))
    if interval_us is not None:
        width = min(interval_us, until-begin)
        keys["time"] = (col("timestamp")-begin) // width
    if step is not None:
        # 0.3 / 0.1 is just below 3 as floats. Prices on a bin edge belong to the upper bin.
        ratio = col("price") / float(step)
        near = ratio.round()
        keys["price_bin"] = pl.when((ratio-near).abs() <= near*1e-12).then(near).otherwise(
            ratio.floor()).cast(pl.Int64)
    if edges:
        keys["size_bin"] = pl.sum_horizontal([(col("size") >= float(e)).cast(pl.Int64) for e in edges])
    # The constant key makes a query without groups an ordinary group.
    names = ["g_" + g for g in group_by] or ["g_"]
    chosen = [keys[g].alias("g_" + g) for g in group_by] or [pl.lit(0).alias("g_")]

    low_size, high_size, low_price, high_price = bounds
    conditions = [test(value) for value, test in (
        (side, col("order_side").__eq__), (low_size, col("size").__ge__), (high_size, col("size").__lt__),
        (low_price, col("price").__ge__), (high_price, col("price").__lt__),
        (hours, hour.is_in), (weekdays, weekday.is_in)) if value is not None]

    # Each day becomes one row per group. merge joins those rows without loss, so only one day
    # of trades is in memory at a time.
    amount = exact(col("size"))
    price, size = col("price"), col("size")
    part = dict(n=pl.len().cast(pl.Int64), volume=amount.sum(), buy=amount.filter(col("order_side") == "Buy").sum(),
                notional=(price*size).sum(), open=price.first(), high=price.max(), low=price.min(), close=price.last(),
                first_us=col("timestamp").first(), last_us=col("timestamp").last(), max_size=size.max(),
                size_mean=size.mean(), size_var=size.var(ddof=0), price_mean=price.mean(), price_var=price.var(ddof=0))
    merge = {name: col(name).sum() for name in ("n", "volume", "buy", "notional")}
    merge.update(open=col("open").first(), close=col("close").last(), high=col("high").max(), low=col("low").min(),
                 first_us=col("first_us").first(), last_us=col("last_us").last(), max_size=col("max_size").max())
    n = col("n")
    for field in ("size", "price"):
        mean, var = col(field + "_mean"), col(field + "_var")
        total = (mean*n).sum() / n.sum()
        merge[field + "_mean"] = total
        merge[field + "_var"] = (n*(var + (mean-total)**2)).sum() / n.sum()

    ranks = {m: PERCENTILE.fullmatch(m).groups() for m in metrics if m not in METRICS}
    fields = sorted({field for field, _ in ranks.values()})
    needed = sorted({p for m in metrics if m in METRICS for p in METRICS[m]} | {"n"})
    parts, counts = [], {field: [] for field in fields}
    rows = 0
    held = dict.fromkeys(fields, 0)
    for frame in _frames(info, symbol, exchange, first, begin, until):
        frame = frame.filter(conditions) if conditions else frame
        frame = frame.with_columns(chosen)
        day = frame.group_by(names).agg([part[p].alias(p) for p in needed]).collect()
        parts.append(day)
        rows += len(day)
        if rows > MAX_GROUPS:
            # The same group can be in many days. Only different groups count.
            parts = [pl.concat(parts).group_by(names).agg([merge[p].alias(p) for p in needed])]
            rows = len(parts[0])
            if rows > MAX_GROUPS:
                raise ValueError("TOO_MANY_GROUPS")
        for field in fields:
            # Exact percentiles from the number of trades at each distinct value.
            counts[field].append(frame.group_by([*names, field]).agg(pl.len().cast(pl.Int64).alias("n")).collect())
            held[field] += len(counts[field][-1])
            if held[field] > MAX_VALUES:
                counts[field] = [pl.concat(counts[field]).group_by([*names, field]).agg(n.sum())]
                held[field] = len(counts[field][0])
                if held[field] > MAX_VALUES:
                    raise ValueError("TOO_MANY_DISTINCT_VALUES")
    table = pl.concat(parts).group_by(names).agg([merge[p].alias(p) for p in needed])

    volume, buy = col("volume"), col("buy")
    real = volume.cast(pl.Float64)
    final = dict(count=n, buy_volume=buy, sell_volume=volume-buy, delta=buy-(volume-buy),
                 buy_ratio=buy.cast(pl.Float64)/real, vwap=col("notional")/real,
                 mean_size=col("size_mean"), std_size=col("size_var").sqrt(),
                 mean_price=col("price_mean"), std_price=col("price_var").sqrt())
    table = table.select(*names, *[final.get(m, col(m)).alias(m) for m in metrics if m in METRICS])
    for field in fields:
        values = (pl.concat(counts[field]).group_by([*names, field]).agg(n.sum()).sort([*names, field])
                  .with_columns(n.cum_sum().over(names).alias("seen"), n.sum().over(names).alias("all")))
        for metric, (source, rank) in ranks.items():
            if source == field:
                found = (values.filter(col("seen")*100 >= col("all")*int(rank))
                         .group_by(names).agg(col(field).min().alias(metric)))
                table = table.join(found, on=names, how="left")

    order = list(names)
    down = [False]*len(order)
    if sort_by is not None:
        lead = "g_" + sort_by if sort_by in group_by else sort_by
        order = [lead] + [name for name in names if name != lead]
        down = [descending] + [False]*(len(order)-1)
    elif descending:
        down = [True]*len(order)
    table = table.sort(order, descending=down)

    items = []
    for r in table.slice(offset, limit).iter_rows(named=True):
        item = {}
        for g in group_by:
            key = r["g_" + g]
            if g == "time":
                t = begin + key*width
                item.update(from_us=t, to_us=min(t+interval_us, until), complete=t+interval_us <= until)
            elif g == "date":
                item[g] = _date(key)
            elif g == "price_bin":
                item.update(price_from=_text(step*key), price_to=_text(step*(key+1)))
            elif g == "size_bin":
                item.update(size_from=_text(edges[key-1]) if key else "0",
                            size_to=_text(edges[key]) if key < len(edges) else None)
            else:
                item[g] = key
        item.update({m: _text(r[m]) for m in metrics})
        items.append(item)
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol,
                volume_unit=symbol.split("/")[0], timezone=timezone_name, items=items, total_groups=len(table),
                next_offset=offset+limit if offset+limit < len(table) else None)


def _date(days):
    from datetime import date, timedelta
    return (date(1970, 1, 1) + timedelta(days=days)).isoformat()
