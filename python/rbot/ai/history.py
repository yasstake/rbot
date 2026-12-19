"""Binance spot, completed UTC days only."""
from typing import Any, Dict, Optional
import hashlib
import io
import json
import os
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from statistics import median

from rbot import Binance, MarketCatalog, get_data_root
from . import page

DAY = 86400_000000


def interval(start, end):
    epoch = date(1970, 1, 1)
    first, stop = (date.fromisoformat(s) for s in (start, end))
    if (start, end) != (first.isoformat(), stop.isoformat()):
        raise ValueError("EXPECTED_YYYY_MM_DD")
    if not epoch < first < stop <= datetime.now(timezone.utc).date() or (stop-first).days > 366:
        raise ValueError("EXPECTED_1_TO_366_COMPLETED_UTC_DAYS")
    return (first-epoch).days * DAY, (stop-epoch).days * DAY


def archive(symbol):
    if symbol not in MarketCatalog.symbols("binance", "spot", False):
        raise ValueError("UNKNOWN_SYMBOL")
    name = MarketCatalog.market("binance", symbol).trade_symbol
    folder = Path(get_data_root()) / "BINANCE" / "spot" / name / "PRODUCTION" / "ARCHIVE"
    return folder, name


def sync(symbol: str, start: str, end: str, max_bytes: int = 10_000_000_000):
    """CLI only. Fetch missing/invalid completed days, preserving unverified files."""
    return _index(symbol, start, end, max_bytes)


def index_history(symbol: str, start: str, end: str):
    """Verify existing archives and build local indexes without downloading."""
    return _index(symbol, start, end, None)


def _index(symbol, start, end, max_bytes):
    first, stop = interval(start, end)
    folder, name = archive(symbol)
    market = Binance(production=True).open_market(symbol)
    for t in range(first, stop, DAY):
        report = market.verify_data(t, t+DAY)[0]
        if max_bytes is not None and report["status"] in ("missing", "invalid"):
            if sum(p.stat().st_size for p in folder.iterdir()) >= max_bytes:
                raise ValueError("ARCHIVE_BUDGET_REACHED")
            market.repair_data(t, t+DAY)
            report = market.verify_data(t, t+DAY)[0]
        path = folder / (name + "-" + report["date"] + ".parquet")
        record = dict(status=report["status"], checked_at=datetime.now(timezone.utc).isoformat())
        if record["status"] == "ok":
            import pyarrow.parquet as pq
            ids = pq.read_table(path, columns=["id"]).column("id")
            record.update(first_id=ids[0].as_py(), last_id=ids[-1].as_py(),
                          count=len(ids), sha256=path.with_suffix(".parquet.binance-spot-v2.sha256").read_text().strip())
        tmp = path.with_suffix(".index.%d" % os.getpid())
        tmp.write_text(json.dumps(record))
        tmp.replace(path.with_suffix(".index.json"))
    return get_data_coverage(symbol, start, end)


def get_data_coverage(symbol: str, start: str, end: str) -> Dict[str, Any]:
    """Inspect indexed Binance spot days. ISO dates [start,end) UTC. No download."""
    first, stop = interval(start, end)
    folder, name = archive(symbol)
    days = []
    for t in range(first, stop, DAY):
        key = datetime.fromtimestamp(t//1000000, timezone.utc).strftime("%Y%m%d")
        path = folder / (name + "-" + key + ".parquet")
        index = path.with_suffix(".index.json")
        row = {"status": "not_inspected"}
        if index.exists():
            row = json.loads(index.read_text())
            if not path.exists():
                row["status"] = "missing"
            elif path.stat().st_mtime_ns > index.stat().st_mtime_ns:
                row["status"] = "changed"
        if (days and days[-1]["status"] == "ok" and row["status"] == "ok"
                and int(row["first_id"]) != int(days[-1]["last_id"])+1):
            row["status"] = "cross_day_id_gap"
        days.append(dict(date=key, **row))
    identity = [symbol, [(r["date"], r["status"], r.get("sha256")) for r in days]]
    return dict(schema_version=1, symbol=symbol, start=start, end=end, days=days,
                verified_days=sum(r["status"] == "ok" for r in days),
                dataset_id=hashlib.sha256(json.dumps(identity).encode()).hexdigest())


def ticks(symbol, start, end, dataset_id, partial=False, full=False, window=None, id_range=None):
    import pyarrow.parquet as pq
    from bisect import bisect_left
    info = get_data_coverage(symbol, start, end)
    if dataset_id != info["dataset_id"]:
        raise ValueError("STALE_DATASET")
    if not partial and len(info["days"]) != info["verified_days"]:
        raise ValueError("INCOMPLETE_DATA")
    folder, name = archive(symbol)
    columns = ["timestamp", "price", "size"]
    if full:
        columns.extend(["order_side", "id"])
    first, _ = interval(start, end)
    for index, row in enumerate(info["days"]):
        if window and (first+(index+1)*DAY <= window[0] or first+index*DAY >= window[1]):
            continue
        if row["status"] != "ok":
            continue
        if id_range and (int(row["last_id"]) < id_range[0] or int(row["first_id"]) >= id_range[1]):
            continue
        data = (folder / (name + "-" + row["date"] + ".parquet")).read_bytes()
        if hashlib.sha256(data).hexdigest() != row["sha256"]:
            raise ValueError("STALE_DATASET")
        source = pq.ParquetFile(io.BytesIO(data))
        if id_range:
            # Verification guarantees consecutive IDs within each indexed day.
            batch_id = int(row["first_id"])
        for batch in source.iter_batches(columns=columns):
            if id_range:
                lower = max(0, id_range[0] - batch_id)
                upper = min(len(batch), id_range[1] - batch_id)
                batch_id += len(batch)
                if upper <= 0:
                    break
                if upper <= lower:
                    continue
                batch = batch.slice(lower, upper-lower)
            if window:
                times = batch.column(0)
                if times[0].as_py() >= window[1]:
                    break
                if times[-1].as_py() < window[0]:
                    continue
                # Verified timestamps are sorted. Slicing also supports Polars
                # string_view columns, for which Arrow filter lacks a take kernel.
                lo = bisect_left(times, window[0], key=lambda v: v.as_py())
                hi = bisect_left(times, window[1], lo=lo, key=lambda v: v.as_py())
                batch = batch.slice(lo, hi-lo)
            yield from zip(*(col.to_pylist() for col in batch.columns))


def bars(stream, seconds, origin=0):
    if type(seconds) is not int or seconds <= 0:
        raise ValueError("INVALID_INTERVAL")
    return _bars_us(stream, seconds * 1_000_000, origin)


def _bars_us(stream, width, origin):
    if type(width) is not int or width <= 0:
        raise ValueError("INVALID_INTERVAL")
    bar = None
    for t, price, size in stream:
        key = origin + (t-origin) // width * width
        if not bar or key != bar["timestamp"]:
            if bar:
                yield bar
            bar = dict(timestamp=key, open=price, high=price, low=price, volume=0)
        bar["high"] = max(bar["high"], price)
        bar["low"] = min(bar["low"], price)
        bar["close"] = price
        bar["volume"] += size
    if bar:
        yield bar


def get_ohlcv(symbol: str, start: str, end: str, dataset_id: str, seconds: int = 3600,
              offset: int = 0, limit: int = 50) -> Dict[str, Any]:
    """OHLCV for any positive integer seconds, aligned to start at UTC midnight. Empty intervals omitted."""
    from itertools import islice
    page([], offset, limit)
    first, stop = interval(start, end)
    stream = bars(ticks(symbol, start, end, dataset_id), seconds, first)
    rows = list(islice(stream, offset, offset+limit+1))
    return dict(schema_version=1, dataset_id=dataset_id, seconds=seconds, symbol=symbol,
                items=[dict({k: v if k == "timestamp" else str(v) for k,v in r.items()},
                            complete=r["timestamp"]+seconds*1000000 <= stop)
                       for r in rows[:limit]],
                next_offset=offset+limit if len(rows)>limit else None)


def get_ohlc(symbol: str, start: str, end: str, dataset_id: str, interval_us: int,
             from_us: Optional[int] = None, to_us: Optional[int] = None,
             limit: int = 50) -> Dict[str, Any]:
    """Build OHLC directly from trades. Any positive microsecond interval (90s=90000000).
    Anchor at from_us, defaulting to UTC start. End exclusive. Skip empty bars.
    Resume with next_from_us and the same to_us. A clipped final bar has complete=false."""
    first, stop = interval(start, end)
    begin = first if from_us is None else from_us
    until = stop if to_us is None else to_us
    if not first <= begin < until <= stop:
        raise ValueError("INVALID_WINDOW")
    if not 1 <= limit <= 200:
        raise ValueError("INVALID_PAGE")
    stream = ticks(symbol, start, end, dataset_id, window=(begin, until))
    rows = []
    cursor = None
    for bar in _bars_us(stream, interval_us, begin):
        t = bar["timestamp"]
        if len(rows) == limit:
            cursor = t
            break
        close_at = t + interval_us
        rows.append(dict(from_us=t, to_us=min(close_at, until), complete=close_at <= until,
                         open=str(bar["open"]), high=str(bar["high"]),
                         low=str(bar["low"]), close=str(bar["close"])))
    return dict(schema_version=1, dataset_id=dataset_id, symbol=symbol,
                interval_us=interval_us, items=rows, next_from_us=cursor)


def analyze_market(symbol: str, start: str, end: str, dataset_id: str,
                   timezone_name: str = "UTC", partial: bool = False,
                   price_step: int = 0) -> Dict[str, Any]:
    """Hourly volume and range by weekday/weekend, or volume by price bin if step > 0."""
    from zoneinfo import ZoneInfo
    if timezone_name not in ("UTC", "Asia/Tokyo") or price_step < 0:
        raise ValueError("INVALID_GROUP")
    zone = ZoneInfo(timezone_name)
    info = get_data_coverage(symbol, start, end)
    stream = ticks(symbol, start, end, dataset_id, partial)
    rows = []
    if price_step:
        volumes = defaultdict(float)
        for _, price, size in stream:
            volumes[int(Decimal(str(price)) // price_step)*price_step] += size
            if len(volumes) > 200:
                raise ValueError("INCREASE_PRICE_STEP")
        rows = [dict(lower=str(k), volume=str(v)) for k,v in sorted(volumes.items())]
    else:
        groups = defaultdict(list)
        for bar in bars(stream, 3600):
            local = datetime.fromtimestamp(bar["timestamp"]//1000000, zone)
            groups[local.weekday() >= 5, local.hour].append(bar)
        for (weekend, hour), group in sorted(groups.items()):
            values = [b["volume"] for b in group]
            ranges = [(b["high"]-b["low"])/b["open"] for b in group]
            rows.append(dict(weekend=weekend, hour=hour, count=len(group),
                             mean_volume=str(sum(values)/len(values)), median_volume=str(median(values)),
                             mean_range_ratio=str(sum(ranges)/len(ranges))))
    return dict(schema_version=1, dataset_id=dataset_id, start=start, end=end,
                symbol=symbol, volume_unit=symbol.split("/")[0], timezone=timezone_name,
                price_step=price_step, items=rows,
                excluded=[r for r in info["days"] if r["status"] != "ok"])
