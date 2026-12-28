"""Where local market data is kept and how much disk space it uses. Read only."""
from typing import Any, Dict
import os
import re
import shutil
from pathlib import Path

from rbot import get_data_root
from . import page

KINDS = ("archive", "database", "backup", "capture", "other")
DAY_FILE = re.compile(r"-([0-9]{8})\.parquet")


def _kind(parts):
    name = parts[-1]
    if parts[0] == "CAPTURES":
        return "capture"
    if name.endswith(".bak"):
        return "backup"
    if "ARCHIVE" in parts[:-1]:
        return "archive"
    # SQLite keeps recent rows in the -wal and -shm files next to the DB.
    if re.search(r"\.db(-wal|-shm|-journal)?$", name):
        return "database"
    return "other"


def _files(root):
    """(path parts below root, size). Links are not followed."""
    for folder, _, names in os.walk(root):
        for name in names:
            path = Path(folder, name)
            try:
                if not path.is_symlink():
                    yield path.relative_to(root).parts, path.stat().st_size
            except FileNotFoundError:
                pass  # SQLite removes its -wal file when the last writer closes.


def get_storage_info(offset: int = 0, limit: int = 50) -> Dict[str, Any]:
    """Show where local data is stored (data_root) and the bytes it uses, in total and per
    market, largest first. archive: daily parquet files and their indexes. database: SQLite with
    recent trades. backup: files kept by repairs. capture: order
    book captures, not counted in a market. other: anything else, such as AI research results.
    archive_days counts daily files, verified or not; use get_data_coverage to verify.
    disk_free_bytes is the space left on that disk. Reads file sizes only, changes nothing."""
    page([], offset, limit)
    root = Path(get_data_root())
    total = dict.fromkeys(KINDS, 0)
    markets = {}
    for parts, size in _files(root):
        kind = _kind(parts)
        total[kind] += size
        # <EXCHANGE>/<category>/<trade symbol>/<PRODUCTION or TEST>/...
        if kind == "capture" or len(parts) < 5 or parts[3] not in ("PRODUCTION", "TEST"):
            continue
        row = markets.setdefault(parts[:4], dict(bytes=dict.fromkeys(KINDS, 0), days=[]))
        row["bytes"][kind] += size
        day = DAY_FILE.search(parts[-1]) if kind == "archive" else None
        if day and parts[-1].endswith(day[0]):
            row["days"].append(day[1])
    items = [dict(exchange=key[0].lower(), category=key[1], trade_symbol=key[2],
                  production=key[3] == "PRODUCTION", path=str(root.joinpath(*key)),
                  total_bytes=sum(row["bytes"].values()), bytes=row["bytes"],
                  archive_days=len(row["days"]), first_day=min(row["days"], default=None),
                  last_day=max(row["days"], default=None))
             for key, row in markets.items()]
    items.sort(key=lambda r: (-r["total_bytes"], r["path"]))
    # The folder may not exist before the first download.
    disk = next(p for p in (root, *root.absolute().parents) if p.exists())
    result = dict(page(items, offset, limit), data_root=str(root), exists=root.is_dir(),
                  total_bytes=sum(total.values()), bytes=total,
                  disk_free_bytes=shutil.disk_usage(disk).free)
    if not any(r["archive_days"] for r in items):
        result["next_step"] = ("No history is stored yet. Ask the user which market and dates to use, call "
                               "get_data_coverage for them, and show its suggested_commands to the user to run.")
    return result
