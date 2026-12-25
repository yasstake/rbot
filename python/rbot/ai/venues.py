"""Public daily trade downloads for the local CLI. No account credentials."""
import gzip
import hashlib
import io
import json
import os
import tempfile
from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen

DAY = 86_400_000_000


def published_after(exchange, spot):
    """Time from the end of a UTC day until its file is usually there. From the Last-Modified
    headers of 20 days in December 2026, rounded up. Only a hint for the user."""
    minutes = {"bitbank": 15, "bybit": 125 if spot else 75, "binance": 190}
    return timedelta(minutes=minutes[exchange])


def public_day(exchange, name, day, spot):
    """Decode the distinct spot, linear and Bitbank feeds into rbot column order."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.csv as csv

    symbol = quote(name, safe="")
    iso = datetime.fromtimestamp(day // 1_000_000, timezone.utc).date().isoformat()
    key = iso.replace("-", "")
    if exchange == "bitbank":
        url = f"https://public.bitbank.cc/{symbol}/transactions/{key}"
        with urlopen(url, timeout=60) as response:
            data = json.load(response)
        if data["success"] != 1:
            raise ValueError("TRANSACTIONS_UNAVAILABLE")
        rows = data["data"]["transactions"]
        times = [int(t["executed_at"])*1000 for t in rows]
        sides = [t["side"].capitalize() for t in rows]
        prices = [float(t["price"]) for t in rows]
        sizes = [float(t["amount"]) for t in rows]
        ids = [str(t["transaction_id"]) for t in rows]
    elif exchange == "bybit":
        suffix = f"spot/{symbol}/{symbol}_{iso}" if spot else f"trading/{symbol}/{symbol}{iso}"
        fields = ["timestamp", "side", "price", "volume" if spot else "size",
                  "id" if spot else "trdMatchID"]
        if not spot:
            fields.append("symbol")
        options = csv.ConvertOptions(include_columns=fields, column_types={
            fields[4]: pa.string(), "timestamp": pa.int64() if spot else pa.decimal128(18, 6)})
        with urlopen(f"https://public.bybit.com/{suffix}.csv.gz", timeout=60) as response:
            with gzip.GzipFile(fileobj=response) as stream:
                table = csv.read_csv(stream, convert_options=options)
        if not spot and (table["symbol"].null_count or not pc.all(pc.equal(table["symbol"], name)).as_py()):
            raise ValueError("UNEXPECTED_SYMBOL")
        ts = table["timestamp"]
        times = pc.multiply_checked(ts, 1000 if spot else 1_000_000).cast(pa.int64())
        sides = pc.utf8_capitalize(table["side"])
        prices = table["price"].cast(pa.float64())
        sizes = table[fields[3]].cast(pa.float64())
        ids = table[fields[4]]
        if spot:
            # The spot CSV restarts its sequence each UTC day.
            ids = pc.binary_join_element_wise(key, ids, ":")
    else:
        raise ValueError("UNKNOWN_EXCHANGE")
    return pa.table(dict(timestamp=times, order_side=sides, price=prices, size=sizes, id=ids))


def inspect_day(path, day, exchange, spot):
    """Check file integrity and row order without assuming consecutive exchange IDs."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    if not path.exists():
        return dict(status="missing")
    try:
        data = path.read_bytes()
        table = pq.ParquetFile(io.BytesIO(data)).read()
        columns = ["timestamp", "order_side", "price", "size", "id"]
        if not len(table) or table.column_names != columns or any(c.null_count for c in table.columns):
            return dict(status="invalid")
        ts, sides, prices, sizes, ids = table.columns
        if (ts.type != pa.int64() or pc.min(ts).as_py() < day or pc.max(ts).as_py() >= day+DAY
                or (len(ts) > 1 and pc.min(pc.pairwise_diff(ts.combine_chunks())).as_py() < 0)):
            return dict(status="invalid")
        if not set(pc.unique(sides.cast(pa.string())).to_pylist()) <= {"Buy", "Sell"}:
            return dict(status="invalid")
        for values in (prices, sizes):
            if (values.type != pa.float64() or not pc.all(pc.is_finite(values)).as_py()
                    or pc.min(values).as_py() <= 0):
                return dict(status="invalid")
        if not isinstance(ids[0].as_py(), str):
            return dict(status="invalid")
        ids = ids.cast(pa.string())
        if (pc.count_distinct(ids).as_py() != len(table)
                or not pc.all(pc.match_substring_regex(ids, r"^[A-Za-z0-9_:.-]{1,128}$")).as_py()):
            return dict(status="invalid")
        if exchange == "bybit" and spot:
            key = datetime.fromtimestamp(day // 1_000_000, timezone.utc).strftime("%Y%m%d")
            if not pc.all(pc.match_substring_regex(ids, "^"+key+r":[0-9]+$")).as_py():
                return dict(status="unverified")
        return dict(status="ok", sha256=hashlib.sha256(data).hexdigest(), count=len(table),
                    first_id=ids[0].as_py(), last_id=ids[-1].as_py())
    except (pa.ArrowException, ValueError, TypeError, KeyError):
        return dict(status="invalid")


def index_day(path, day, exchange, name, spot, download):
    import pyarrow as pa
    import pyarrow.parquet as pq
    record = inspect_day(path, day, exchange, spot)
    if not download or record["status"] != "missing":
        return record
    try:
        table = public_day(exchange, name, day, spot)
        with tempfile.TemporaryDirectory(dir=path.parent) as temp:
            staged = Path(temp) / "day.parquet"
            pq.write_table(table, staged)
            checked = inspect_day(staged, day, exchange, spot)
            if checked["status"] == "ok":
                os.link(staged, path)
            return checked
    except HTTPError as exc:
        return dict(status="missing", reason="FILE_NOT_FOUND" if exc.code == 404 else "DOWNLOAD_OR_DECODE_FAILED")
    except (URLError, TimeoutError, pa.ArrowException, ValueError, KeyError, TypeError, EOFError, gzip.BadGzipFile):
        return dict(status="missing", reason="DOWNLOAD_OR_DECODE_FAILED")
