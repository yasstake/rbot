"""Short recordings of order books. Only list_board_captures is an MCP tool; the others are
commands for the person at the terminal. The recordings live in CAPTURES/board of the data
root and never touch the trade history."""
from contextlib import contextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time

import rbot
from rbot import MarketCatalog, get_data_root
from rbot.rbot import mask_secrets
from . import page

EXCHANGES = {"binance": "Binance", "bitbank": "Bitbank", "bybit": "Bybit", "hyperliquid": "Hyperliquid"}
KEEP_DAYS = 7
MAX_SECONDS = 3600
MAX_NOTE = 500
MIN_FREE_BYTES = 1_000_000_000
PARTIAL = ".partial"
NEXT_STEP = ("Pass a capture_id to analyze_board. To record another market or time, change exchange (%s), symbol "
             "and seconds (up to %d) in suggested_commands, show the command to the user and wait for their yes. Never "
             "record, keep or delete on your own. No MCP tool can do it."
             % (", ".join(EXCHANGES), MAX_SECONDS))
# The recorder writes meta.json every 10 seconds, even in a quiet market.
SILENT_SECONDS = 60
# An empty file next to meta.json, which only the recorder may write: it may go on after
# the computer slept, and would undo a change.
KEEP = "keep"
OWN_FILE = re.compile(r"meta\.json|(board|trades|ranges)(-[0-9]+)?\.parquet|\.tmp\w+|\.DS_Store")


def _record_command(system=os.name):
    args = ["rbot-ai", "capture_board", json.dumps(dict(exchange="bybit", symbol="BTC/USDT:USDT", seconds=600))]
    # cmd.exe knows no single quotes.
    return subprocess.list2cmdline(args) if system == "nt" else shlex.join(args)


def _next_step(system=os.name):
    windows = " It is for the Command Prompt (cmd.exe); PowerShell needs other quotes."
    return NEXT_STEP + (windows if system == "nt" else "")


def _root():
    return Path(get_data_root()) / "CAPTURES" / "board"


def _lock(path):
    """The open file, locked for this process, or None if another one has the lock. The
    system frees it when the process ends in any way, but not while the computer sleeps."""
    file = open(path, "ab")
    try:
        if os.name == "nt":
            import msvcrt
            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (BlockingIOError, PermissionError):
        file.close()
        return None
    except BaseException:
        file.close()
        raise
    return file


@contextmanager
def _one_at_a_time():
    """Keeping and deleting wait for each other. Otherwise a capture could vanish although
    its owner was just told that it is kept."""
    if not _root().is_dir():
        yield  # No captures yet.
        return
    while True:
        file = _lock(_root() / ".lock")
        if file:
            break
        time.sleep(0.05)
    with file:
        yield


@contextmanager
def _recording(capture_id):
    """Held by the recorder from before its folder exists until it is complete."""
    path = _root() / (capture_id + ".lock")
    file = _lock(path)
    if file is None:
        raise ValueError("CAPTURE_IS_RECORDING")
    try:
        with file:
            yield
    finally:
        with suppress(OSError):  # Windows: somebody is just looking at it.
            path.unlink()


def _has_recorder(capture_id):
    """meta.json tells when the recorder last wrote, not whether it is gone."""
    path = _root() / (capture_id + ".lock")
    if not path.exists():
        return False
    file = _lock(path)
    if file is None:
        return True
    file.close()
    return False


def _remove(row):
    shutil.rmtree(row["path"])
    with suppress(OSError):  # Left by a killed recorder.
        (_root() / (row["capture_id"] + ".lock")).unlink()


def _iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _describe(folder):
    """One row. status: complete, recording, interrupted (the recorder was killed) or
    unreadable. Reads meta.json and file sizes only."""
    partial = folder.name.endswith(PARTIAL)
    row = dict(capture_id=folder.name[:-len(PARTIAL)] if partial else folder.name, status="unreadable",
               path=str(folder), bytes=sum(p.stat().st_size for p in folder.iterdir() if p.is_file()))
    try:
        written = (folder / "meta.json").stat().st_mtime
        meta = json.loads((folder / "meta.json").read_text(encoding="utf-8"))
        end = meta["ended"] / 1e6 if meta["ended"] else written
        gaps = [(gap["end"] or end * 1e6) - gap["start"] for gap in meta["gaps"]]
        status = "complete" if not partial else (
            "recording" if time.time() - written < SILENT_SECONDS else "interrupted")
        keep = (folder / KEEP).exists()
        expires = None if keep or status == "recording" else end + KEEP_DAYS * 86400
        found = dict({key: meta[key] for key in ("exchange", "category", "symbol", "trade_symbol", "production",
                                                 "feed", "stopped_by", "board_rows", "trade_rows")},
                   note=meta.get("note"), keep=keep, start=_iso(meta["started"] / 1e6), end=_iso(end),
                   seconds=round(end - meta["started"] / 1e6, 1),
                   gaps=len(gaps), gap_seconds=round(sum(gaps) / 1e6, 1),
                   expires=expires and _iso(expires), expired=expires is not None and expires < time.time(),
                   status=status)
        json.dumps(found, allow_nan=False)  # One infinite number would spoil the whole list.
        row.update(found)
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        pass  # Killed before its first write, or not ours.
    return row


def _captures() -> List[Dict[str, Any]]:
    """Newest first. Links are not followed."""
    rows = []
    for folder in _root().iterdir() if _root().is_dir() else ():
        try:
            if folder.is_dir() and not folder.is_symlink():
                rows.append(_describe(folder))
        except FileNotFoundError:
            pass  # Finished or deleted meanwhile.
    return sorted(rows, key=lambda row: (row.get("start", ""), row["capture_id"]), reverse=True)


def _find(capture_id):
    # Only names from the list, so an ID can never lead out of the folder.
    for row in _captures():
        if row["capture_id"] == capture_id:
            return row
    raise ValueError("UNKNOWN_CAPTURE")


def _delete_expired():
    deleted = []
    for row in _captures():
        if not row.get("expired") or _has_recorder(row["capture_id"]):
            continue
        folder = Path(row["path"])
        if any(p.is_symlink() or not p.is_file() or not OWN_FILE.fullmatch(p.name) for p in folder.iterdir()):
            print("Expired, but not deleted, because it holds other files: %s" % folder, file=sys.stderr)
            continue
        _remove(row)
        deleted.append(row["capture_id"])
        print("Deleted the expired capture %s (%.1f MB)" % (row["capture_id"], row["bytes"] / 1e6), file=sys.stderr)
    return deleted


class _Interruptible:
    """Ctrl-C and SIGTERM end the capture and keep it. The handler of rbot would print to
    stdout, which holds the JSON result, and a second Ctrl-C would lose that result."""

    def __enter__(self):
        self.asked = False
        self.old = {}
        if threading.current_thread() is threading.main_thread():
            for number in (signal.SIGINT, signal.SIGTERM):
                self.old[number] = signal.signal(number, self.stop)

    def stop(self, _number, _frame):
        if not self.asked:
            self.asked = True
            print("Stopping. What was recorded so far is kept.", file=sys.stderr)
            raise KeyboardInterrupt

    def __exit__(self, *_):
        for number, handler in self.old.items():
            signal.signal(number, handler)


def capture_board(exchange: str, symbol: str, seconds: int = 600, note: Optional[str] = None) -> Dict[str, Any]:
    """CLI only. Record the deepest public order book and the trades of one market, without
    API keys and without touching the trade history. Ctrl-C ends it early and keeps the data.
    First deletes captures that ended more than 7 days ago, unless keep_board_capture was used."""
    if exchange not in EXCHANGES:
        raise ValueError("UNKNOWN_MARKET")
    if not any(symbol in MarketCatalog.symbols(exchange, category, False) for category in ("spot", "swap")):
        raise ValueError("UNKNOWN_MARKET")
    market = MarketCatalog.market(exchange, symbol)
    if market.active is False:  # None: the catalog does not know, as for Hyperliquid.
        raise ValueError("MARKET_IS_NOT_ACTIVE")
    if type(seconds) is not int or not 1 <= seconds <= MAX_SECONDS:
        raise ValueError("SECONDS_MUST_BE_1_TO_%d" % MAX_SECONDS)
    if note is not None and (not isinstance(note, str) or len(note) > MAX_NOTE):
        raise ValueError("NOTE_MUST_BE_TEXT_UP_TO_%d_CHARACTERS" % MAX_NOTE)
    with _one_at_a_time():
        expired = _delete_expired()
    root = _root()
    root.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(root).free < MIN_FREE_BYTES:
        raise ValueError("LESS_THAN_1_GB_OF_DISK_SPACE_LEFT")
    # Bybit uses the same name for spot and swap.
    name = "-".join((exchange, market.trade_category, re.sub(r"[^A-Za-z0-9_]", "_", market.trade_symbol),
                     datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")))
    print("Recording %s %s for %d seconds. Ctrl-C ends it early and keeps the data." % (exchange, symbol, seconds),
          file=sys.stderr)
    with _recording(name), _Interruptible():
        try:
            getattr(rbot, EXCHANGES[exchange])(True)._capture_board(
                symbol, str(root / name), seconds, None if note is None else mask_secrets(note))
        except (RuntimeError, OSError) as exc:
            raise ValueError("CAPTURE_FAILED: %s" % exc) from exc
    row = _find(name)
    print("Saved %.1f seconds, %.2f MB, %d gaps: %s" % (row["seconds"], row["bytes"] / 1e6, row["gaps"], row["path"]),
          file=sys.stderr)
    return dict(row, schema_version=1, deleted_expired=expired)


def list_board_captures(offset: int = 0, limit: int = 50) -> Dict[str, Any]:
    """List recorded order books, newest first, with their market, UTC period, gaps, size and expiry.
    Pass a capture_id to analyze_board. status interrupted: the recorder was killed, and the data
    up to its last 10 seconds is there. If the market or time you need is missing, the user has to
    agree to a new recording, and only live: past order books cannot be fetched."""
    rows = _captures()
    return dict(page(rows, offset, limit), total_bytes=sum(row["bytes"] for row in rows), folder=str(_root()),
                next_step=_next_step(), suggested_commands=[_record_command()])


def keep_board_capture(capture_id: str) -> Dict[str, Any]:
    """CLI only. Keep a capture until it is deleted by hand."""
    with _one_at_a_time():
        row = _find(capture_id)
        if row["status"] == "unreadable":
            raise ValueError("CAPTURE_IS_UNREADABLE")
        try:
            (Path(row["path"]) / KEEP).touch()
        except FileNotFoundError:  # The recorder finished and renamed the folder just now.
            (Path(_find(capture_id)["path"]) / KEEP).touch()
        return dict(_find(capture_id), schema_version=1)


def delete_board_captures(capture_ids: List[str], confirm: bool = False) -> Dict[str, Any]:
    """CLI only. Show what would be deleted. Deletes only with "confirm": true."""
    if not isinstance(capture_ids, list) or not capture_ids:
        raise ValueError("CAPTURE_IDS_MUST_BE_A_LIST")
    if type(confirm) is not bool:
        raise ValueError("CONFIRM_MUST_BE_TRUE_OR_FALSE")
    with _one_at_a_time():
        # All are checked before the first one goes.
        rows = [_find(capture_id) for capture_id in dict.fromkeys(capture_ids)]
        if any(row["status"] == "recording" or _has_recorder(row["capture_id"]) for row in rows):
            raise ValueError("CAPTURE_IS_RECORDING")
        for row in rows if confirm else ():
            _remove(row)
    if not confirm:
        print('Nothing was deleted. Add "confirm": true to delete these for good.', file=sys.stderr)
    return dict(schema_version=1, deleted=confirm, total_bytes=sum(row["bytes"] for row in rows), items=rows)
