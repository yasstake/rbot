"""Indexed trade archives, completed UTC days only."""
from typing import Any, Dict, Optional
import hashlib
import io
import json
import os
import shlex
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from inspect import signature
from pathlib import Path
from statistics import median

from rbot import Binance, MarketCatalog, get_data_root, runs
from . import VENUES, page
from .venues import DAY, index_day, published_after

NEXT_STEP = ("Show suggested_commands to the user and ask them to run these in a terminal, then wait. "
             "Each command prints the folder it saved to. "
             "Do not run them, and do not fetch the data another way.")


def shift(day, days):
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def _today():
    return datetime.now(timezone.utc).date()


def _both_zones(moment):
    """2026-12-25 00:15 UTC (2026-12-25 09:15 JST)"""
    japan = moment.astimezone(timezone(timedelta(hours=9)))
    return "%s UTC (%s JST)" % tuple(t.strftime("%Y-%m-%d %H:%M") for t in (moment, japan))


def period_hint():
    """What to change after EXPECTED_1_TO_366_COMPLETED_UTC_DAYS."""
    today = _today()
    ends = datetime.combine(today + timedelta(days=1), datetime.min.time(), timezone.utc)
    return (": use 1 to 366 days that have ended in UTC, with start not after end. The last one is %s. "
            "%s is still in progress and ends at %s." % (today - timedelta(days=1), today, _both_zones(ends)))


def _unavailable(day, reason, exchange, symbol):
    """A requested day without a public file yet, and when to try again."""
    ready = (datetime.combine(date.fromisoformat(day), datetime.min.time(), timezone.utc)
             + timedelta(days=1) + published_after(exchange, ":" not in symbol))
    why = ("has not ended in UTC" if reason == "UTC_DAY_NOT_FINISHED" else "is not published by %s yet" % exchange)
    return dict(date=day, reason=reason, expected_at=ready.isoformat(),
                message="%s %s. The file is usually available by %s." % (day, why, _both_zones(ready)))


def _finished(start, end, exchange, symbol):
    """The part of the period that has ended in UTC, and the days cut off. A calendar ahead of UTC
    can already be at tomorrow, so that date is accepted too. Later dates are typing errors."""
    today = _today()
    try:
        first, wanted = (date.fromisoformat(s) for s in (start, end))
    except ValueError:
        raise ValueError("EXPECTED_YYYY_MM_DD") from None
    if (start, end) != (first.isoformat(), wanted.isoformat()):
        raise ValueError("EXPECTED_YYYY_MM_DD")
    # Only an end of today or tomorrow is handled here. interval reports everything else.
    if first > wanted or not today <= wanted <= today + timedelta(days=1):
        return end, []
    days = [day for day in (today, today + timedelta(days=1)) if first <= day <= wanted]
    cut = [_unavailable(day.isoformat(), "UTC_DAY_NOT_FINISHED", exchange, symbol) for day in days]
    end = (today - timedelta(days=1)).isoformat()
    if end < start:
        raise ValueError("NO_FINISHED_UTC_DAYS: " + " ".join(row["message"] for row in cut))
    return end, cut


def interval(start, end):
    """UTC dates, end day included, as [first, stop) in microseconds."""
    epoch = date(1970, 1, 1)
    first, last = (date.fromisoformat(s) for s in (start, end))
    if (start, end) != (first.isoformat(), last.isoformat()):
        raise ValueError("EXPECTED_YYYY_MM_DD")
    if not epoch < first <= last < _today() or (last-first).days >= 366:
        raise ValueError("EXPECTED_1_TO_366_COMPLETED_UTC_DAYS")
    return (first-epoch).days * DAY, ((last-epoch).days+1) * DAY


def periods(plan):
    """Plan boundaries in microseconds. The split day opens the evaluation period."""
    first, stop = interval(plan["start"], plan["end"])
    split, _ = interval(plan["split"], plan["end"])
    if split <= first:
        raise ValueError("EXPECTED_START_BEFORE_SPLIT")
    return first, split, stop


def archive(symbol, exchange="binance"):
    category = "swap" if ":" in symbol else "spot"
    if (exchange not in VENUES or (category == "swap" and exchange != "bybit")
            or symbol not in MarketCatalog.symbols(exchange, category, False)):
        raise ValueError("UNKNOWN_MARKET")
    name = MarketCatalog.market(exchange, symbol).trade_symbol
    kind = "linear" if category == "swap" else "spot"
    folder = Path(get_data_root()) / exchange.upper() / kind / name / "PRODUCTION" / "ARCHIVE"
    return folder, name


def market_id(exchange, symbol):
    """The name of a market in runs.sqlite. Files here are always of the production market."""
    config = json.loads(repr(MarketCatalog.market(exchange, symbol)))
    return runs.market_id(dict(exchange=config["exchange_name"], production=True, category=config["trade_category"],
                               symbol=config["unified_symbol"]))


def notes_holdout(fn):
    """Add held_back_by_study to the result of a data tool that was asked for days that a study holds
    back. These tools still answer: looking at all days is fine for anything but choosing a strategy."""
    shape = signature(fn)

    @wraps(fn)
    def tool(*args, **kwargs):
        result = fn(*args, **kwargs)
        call = shape.bind(*args, **kwargs)
        call.apply_defaults()
        asked = call.arguments
        begin, until = interval(asked["start"], asked["end"])
        if "trade_id" in asked:  # no window: the trades around one
            begin, until = result["items"][0]["timestamp_us"], result["items"][-1]["timestamp_us"] + 1
        if asked.get("from_us") is not None:
            begin = asked["from_us"]
        if asked.get("to_us") is not None:
            until = asked["to_us"]
        legs = asked.get("legs") or [asked]
        # One start per market, for a tool that also used prices from before the window.
        begins = result.pop("_used_from", None) or [begin] * len(legs)
        notes = []
        for leg, start in zip(legs, begins):
            for note in runs.holdout_notes([market_id(leg["exchange"], leg["symbol"])], start, until):
                if note not in notes:  # a study can hold back both markets
                    notes.append(note)
        return dict(result, held_back_by_study=notes) if notes else result
    return tool


def sync(symbol: str, start: str, end: str, max_bytes: int = 10_000_000_000,
         exchange: str = "binance"):
    """CLI only. Download missing public archives and index existing files.
    Covers start 00:00 UTC through the whole end day (00:00 UTC of the next day).
    Days that have not ended in UTC are cut off: effective_end is the last day covered, and
    not_available lists the days without a public file yet and when to expect it."""
    return _index(symbol, start, end, max_bytes, exchange)


def index_history(symbol: str, start: str, end: str, exchange: str = "binance"):
    """Verify existing archives and build local indexes without downloading."""
    return _index(symbol, start, end, None, exchange)


def _index(symbol, start, end, max_bytes, exchange):
    folder, name = archive(symbol, exchange)
    requested_end = end
    end, cut = _finished(start, end, exchange, symbol)
    first, stop = interval(start, end)
    yesterday = (_today() - timedelta(days=1)).isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    market = Binance(production=True).open_market(symbol) if exchange == "binance" else None
    for t in range(first, stop, DAY):
        key = datetime.fromtimestamp(t//1_000_000, timezone.utc).strftime("%Y%m%d")
        path = folder / (name + "-" + key + ".parquet")
        reason = None
        if market is not None:
            report = market.verify_data(t, t+DAY)[0]
            needs_download = report["status"] in ("missing", "invalid")
        else:
            needs_download = not path.exists()
        if max_bytes is not None and needs_download:
            if sum(p.stat().st_size for p in folder.iterdir()) >= max_bytes:
                raise ValueError("ARCHIVE_BUDGET_REACHED")
            if market is not None:
                repaired = market.repair_data(t, t+DAY)[0]
                if repaired["status"] == "failed":
                    reason = "FILE_NOT_FOUND" if "status: 404" in repaired.get("error", "") else "DOWNLOAD_OR_DECODE_FAILED"
                report = market.verify_data(t, t+DAY)[0]
        if market is None:
            record = index_day(path, t, exchange, name, ":" not in symbol, max_bytes is not None)
        else:
            record = dict(status=report["status"])
            if reason:
                record["reason"] = reason
            if record["status"] == "ok":
                import pyarrow.parquet as pq
                ids = pq.read_table(path, columns=["id"]).column("id")
                record.update(first_id=ids[0].as_py(), last_id=ids[-1].as_py(),
                              count=len(ids), sha256=path.with_suffix(".parquet.binance-spot-v2.sha256").read_text().strip())
        # The newest day appears some time after it ends. An older one is not coming.
        day = shift("1970-01-01", t // DAY)
        if record.get("reason") == "FILE_NOT_FOUND" and day == yesterday:
            record["reason"] = "NOT_PUBLISHED_YET"
            cut.insert(0, _unavailable(day, record["reason"], exchange, symbol))
        record["checked_at"] = datetime.now(timezone.utc).isoformat()
        tmp = path.with_suffix(".index.%d" % os.getpid())
        tmp.write_text(json.dumps(record))
        tmp.replace(path.with_suffix(".index.json"))
    # CLI only. get_data_coverage itself is a tool, and shows no local path.
    return dict(get_data_coverage(symbol, start, end, exchange), saved_to=str(folder),
                requested_end=requested_end, effective_end=end, not_available=cut)


@notes_holdout
def get_data_coverage(symbol: str, start: str, end: str, exchange: str = "binance") -> Dict[str, Any]:
    """Inspect indexed UTC days, start through end inclusive, without downloading. Use exchange binance,
    bitbank or bybit with a unified symbol (BTC/USDT:USDT for Bybit linear).
    dataset_id fits this exact start and end only: call again for a shorter or longer period.
    suggested_commands lists CLI commands for the user to run by hand when days are
    missing or unindexed; needs_review lists days those commands cannot fix."""
    first, stop = interval(start, end)
    folder, name = archive(symbol, exchange)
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
        if (exchange == "binance" and days and days[-1]["status"] == "ok" and row["status"] == "ok"
                and int(row["first_id"]) != int(days[-1]["last_id"])+1):
            row["status"] = "cross_day_id_gap"
        days.append(dict(date=key, **row))
    identity = [symbol, [(r["date"], r["status"], r.get("sha256")) for r in days]]
    # Preserve previously issued Binance dataset IDs.
    if exchange != "binance":
        identity.insert(0, exchange)
    commands, review = _suggest(symbol, exchange, folder, name, days)
    result = dict(schema_version=1, exchange=exchange, symbol=symbol, start=start, end=end, days=days,
                  id_continuity_checked=exchange == "binance",
                  verified_days=sum(r["status"] == "ok" for r in days),
                  dataset_id=hashlib.sha256(json.dumps(identity).encode()).hexdigest(),
                  suggested_commands=commands, needs_review=review)
    if commands:
        result["next_step"] = NEXT_STEP
    return result


def _suggest(symbol, exchange, folder, name, days):
    """CLI commands for the user to run by hand. The server never downloads."""
    actions = []
    review = []
    for row in days:
        action = None
        if row["status"] != "ok":
            exists = (folder / (name + "-" + row["date"] + ".parquet")).exists()
            if not exists or exchange == "binance" and row["status"] in ("missing", "invalid"):
                # Binance sync repairs missing or invalid days; other venues only fill absent days.
                action = "sync"
            elif row["status"] in ("not_inspected", "changed"):
                action = "index_history"
            else:
                review.append(row["date"])
        actions.append((row["date"], action))
    commands = []
    for date_key, action in actions:
        day = "-".join((date_key[:4], date_key[4:6], date_key[6:]))
        if action is None:
            continue
        if commands and commands[-1]["action"] == action and commands[-1]["end"] == shift(day, -1):
            commands[-1]["end"] = day
        else:
            commands.append(dict(action=action, start=day, end=day))
    for item in commands:
        args = dict(exchange=exchange, symbol=symbol, start=item["start"], end=item["end"])
        item["command"] = "rbot-ai %s %s" % (item["action"], shlex.quote(json.dumps(args)))
    return commands, review


def _day_file(folder, name, row):
    data = (folder / (name + "-" + row["date"] + ".parquet")).read_bytes()
    if hashlib.sha256(data).hexdigest() != row["sha256"]:
        raise ValueError("STALE_DATASET")
    return io.BytesIO(data)


def _read_day(folder, name, row):
    import pyarrow.parquet as pq
    return pq.ParquetFile(_day_file(folder, name, row))


def _dataset(symbol, start, end, dataset_id, exchange, partial=False):
    info = get_data_coverage(symbol, start, end, exchange)
    if dataset_id != info["dataset_id"]:
        raise ValueError("STALE_DATASET")
    if not partial and len(info["days"]) != info["verified_days"]:
        raise ValueError("INCOMPLETE_DATA")
    return info


def _span(start, end, from_us, to_us):
    """The first microsecond of the dataset and the requested window, by default all of it."""
    first, stop = interval(start, end)
    begin = first if from_us is None else from_us
    until = stop if to_us is None else to_us
    if not first <= begin < until <= stop:
        raise ValueError("INVALID_WINDOW")
    return first, begin, until


def _frames(info, symbol, exchange, first, begin, until):
    """The verified trades of each day in [begin, until), without IDs, as Polars LazyFrames."""
    import polars as pl
    folder, name = archive(symbol, exchange)
    time = pl.col("timestamp")
    for index, row in enumerate(info["days"]):
        if first+(index+1)*DAY <= begin:
            continue
        if first+index*DAY >= until:
            break
        day = pl.read_parquet(_day_file(folder, name, row), columns=["timestamp", "order_side", "price", "size"])
        yield day.lazy().filter((time >= begin) & (time < until)).with_columns(pl.col("order_side").cast(pl.String))


def exact(size):
    """Sizes as decimals that add up without rounding errors. Casting floats directly cuts 2.51
    to 2.5099999999 in older Polars, and is inexact for large sizes in every version. Keeps 10 decimals; the supported exchanges use
    at most 8 (size_unit of the market catalog)."""
    import polars as pl
    kind = pl.Decimal(38, 10)
    # Text gives the written number. Older versions cannot parse 1e-08, which the cast handles.
    return pl.coalesce(size.cast(pl.String).cast(kind, strict=False), (size + 0.25e-10).cast(kind))


def _position(info, folder, name, trade_id):
    """Locate an opaque trade ID by row, retaining the fast Binance path."""
    import pyarrow as pa
    import pyarrow.compute as pc
    offset = 0
    for row in info["days"]:
        if info["exchange"] == "binance":
            if not trade_id.isascii() or not trade_id.isdecimal() or len(trade_id) > 20:
                raise ValueError("INVALID_TRADE_ID")
            relative = int(trade_id) - int(row["first_id"])
            if 0 <= relative < row["count"]:
                return offset + relative
        elif not (info["exchange"] == "bybit" and ":" not in info["symbol"]
                  and not trade_id.startswith(row["date"] + ":")):
            ids = _read_day(folder, name, row).read(columns=["id"]).column(0)
            index = pc.index(ids.cast(pa.string()), trade_id).as_py()
            if index >= 0:
                return offset + index
        offset += row["count"]
    raise ValueError("NOT_FOUND")


def ticks(symbol, start, end, dataset_id, partial=False, full=False, window=None,
          context=None, exchange="binance"):
    info = _dataset(symbol, start, end, dataset_id, exchange, partial)
    folder, name = archive(symbol, exchange)
    columns = ["timestamp", "price", "size"]
    if full:
        columns.extend(["order_side", "id"])
    first, _ = interval(start, end)
    if context:
        trade_id, before, after = context
        center = _position(info, folder, name, trade_id)
        lower, upper = center-before, center+after+1
        offset = 0
    for index, row in enumerate(info["days"]):
        if window and (first+(index+1)*DAY <= window[0] or first+index*DAY >= window[1]):
            continue
        if row["status"] != "ok":
            continue
        if context:
            if offset >= upper:
                break
            if offset + row["count"] <= lower:
                offset += row["count"]
                continue
        source = _read_day(folder, name, row)
        for batch in source.iter_batches(columns=columns):
            if context:
                lo = max(0, lower-offset)
                hi = min(len(batch), upper-offset)
                offset += len(batch)
                if hi <= 0:
                    break
                if hi <= lo:
                    continue
                batch = batch.slice(lo, hi-lo)
            if window:
                times = batch.column(0)
                if times[0].as_py() >= window[1]:
                    break
                if times[-1].as_py() < window[0]:
                    continue
                # Verified timestamps are sorted. Slicing also supports Polars
                # string_view columns, for which Arrow filter lacks a take kernel.
                lo, hi = map(int, times.to_numpy(zero_copy_only=False).searchsorted(window))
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


@notes_holdout
def get_ohlcv(symbol: str, start: str, end: str, dataset_id: str, seconds: int = 3600,
              offset: int = 0, limit: int = 50, exchange: str = "binance") -> Dict[str, Any]:
    """OHLCV for any positive integer seconds, aligned to start at UTC midnight. Empty intervals omitted."""
    from itertools import islice
    page([], offset, limit)
    first, stop = interval(start, end)
    stream = bars(ticks(symbol, start, end, dataset_id, exchange=exchange), seconds, first)
    rows = list(islice(stream, offset, offset+limit+1))
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, seconds=seconds, symbol=symbol,
                items=[dict({k: v if k == "timestamp" else str(v) for k,v in r.items()},
                            complete=r["timestamp"]+seconds*1000000 <= stop)
                       for r in rows[:limit]],
                next_offset=offset+limit if len(rows)>limit else None)


@notes_holdout
def get_ohlc(symbol: str, start: str, end: str, dataset_id: str, interval_us: int,
             from_us: Optional[int] = None, to_us: Optional[int] = None,
             limit: int = 50, exchange: str = "binance") -> Dict[str, Any]:
    """Build OHLC directly from trades. Any positive microsecond interval (90s=90000000).
    Anchor at from_us, defaulting to UTC start. to_us exclusive, defaulting to the end of the end day. Skip empty bars.
    Resume with next_from_us and the same to_us. A clipped final bar has complete=false."""
    first, begin, until = _span(start, end, from_us, to_us)
    if not 1 <= limit <= 200:
        raise ValueError("INVALID_PAGE")
    stream = ticks(symbol, start, end, dataset_id, window=(begin, until), exchange=exchange)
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
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol,
                interval_us=interval_us, items=rows, next_from_us=cursor)


@notes_holdout
def get_ohlcvv(symbol: str, start: str, end: str, dataset_id: str, interval_us: int,
               from_us: Optional[int] = None, to_us: Optional[int] = None,
               limit: int = 50, exchange: str = "binance") -> Dict[str, Any]:
    """OHLC, volume and trade count of Buy (taker buys) and Sell trades separately, per time bar.
    Any positive microsecond interval (90s=90000000) over the whole dataset. Volume is in base currency.
    Anchor at from_us, defaulting to UTC start. to_us exclusive, defaulting to the end of the end day.
    Bars without trades are skipped. A side without trades has null prices and count 0.
    Resume with next_from_us and the same to_us. A clipped final bar has complete=false."""
    first, begin, until = _span(start, end, from_us, to_us)
    if not 1 <= limit <= 200:
        raise ValueError("INVALID_PAGE")
    if type(interval_us) is not int or interval_us <= 0:
        raise ValueError("INVALID_INTERVAL")
    import polars as pl
    info = _dataset(symbol, start, end, dataset_id, exchange)
    # A bar wider than the window is one group. This also keeps the width within 64 bits.
    width = min(interval_us, until-begin)
    keys = ["bar", "order_side"]
    parts = [pl.col("open").first(), pl.col("high").max(), pl.col("low").min(), pl.col("close").last(),
             pl.col("volume").sum(), pl.col("count").sum()]
    price = pl.col("price")
    table = None
    for frame in _frames(info, symbol, exchange, first, begin, until):
        day = (frame.group_by(((pl.col("timestamp")-begin) // width).alias("bar"), "order_side")
               .agg(price.first().alias("open"), price.max().alias("high"), price.min().alias("low"),
                    price.last().alias("close"), exact(pl.col("size")).sum().alias("volume"),
                    pl.len().cast(pl.Int64).alias("count")).collect())
        # A bar can span days. Days are in order, so the first open and the last close stay correct.
        table = day if table is None else pl.concat([table, day]).group_by(keys).agg(parts)
        bars_seen = table["bar"].unique().sort()
        if len(bars_seen) > limit:
            # The extra bar only marks where the next page starts.
            table = table.filter(pl.col("bar") <= bars_seen[limit])
            break
    sides = defaultdict(dict)
    for r in table.sort("bar").iter_rows(named=True):
        sides[r["bar"]][r["order_side"]] = dict(
            open=str(r["open"]), high=str(r["high"]), low=str(r["low"]), close=str(r["close"]),
            volume=format(r["volume"].normalize(), "f"), count=r["count"])
    empty = dict(open=None, high=None, low=None, close=None, volume="0", count=0)
    rows = []
    for bar in list(sides)[:limit]:
        t = begin + bar*width
        rows.append(dict(from_us=t, to_us=min(t+interval_us, until), complete=t+interval_us <= until,
                         buy=sides[bar].get("Buy", empty), sell=sides[bar].get("Sell", empty)))
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, symbol=symbol,
                interval_us=interval_us, volume_unit=symbol.split("/")[0], items=rows,
                next_from_us=begin + list(sides)[limit]*width if len(sides) > limit else None)


@notes_holdout
def analyze_market(symbol: str, start: str, end: str, dataset_id: str,
                   timezone_name: str = "UTC", partial: bool = False,
                   price_step: int = 0, exchange: str = "binance") -> Dict[str, Any]:
    """Hourly volume and range by weekday/weekend, or volume by price bin if step > 0."""
    from zoneinfo import ZoneInfo
    if timezone_name not in ("UTC", "Asia/Tokyo") or price_step < 0:
        raise ValueError("INVALID_GROUP")
    zone = ZoneInfo(timezone_name)
    info = get_data_coverage(symbol, start, end, exchange)
    stream = ticks(symbol, start, end, dataset_id, partial, exchange=exchange)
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
    return dict(schema_version=1, exchange=exchange, dataset_id=dataset_id, start=start, end=end,
                symbol=symbol, volume_unit=symbol.split("/")[0], timezone=timezone_name,
                price_step=price_step, items=rows,
                excluded=[r for r in info["days"] if r["status"] != "ok"])
