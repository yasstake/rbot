"""Commands for order book captures, without a network."""
import json
import os
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import polars as pl
import rbot
os.environ["RBOT_PUBLIC_ONLY"] = "1"
from rbot.ai import boards
from rbot.ai.boards import capture_board, delete_board_captures, keep_board_capture, list_board_captures
from rbot.ai.depth import analyze_board

DAY = 86400


class Recorder:
    """Stands in for an exchange class. Writes what the Rust recorder writes."""
    error = None
    interrupt = False
    calls = []

    def __init__(self, production):
        assert production

    def _capture_board(self, symbol, folder, seconds, note=None):
        self.calls.append((symbol, seconds, note))
        if self.error:
            raise RuntimeError(self.error)
        if self.interrupt:
            try:
                os.kill(os.getpid(), signal.SIGINT)
                time.sleep(5)
            except KeyboardInterrupt:
                os.kill(os.getpid(), signal.SIGINT)  # Impatient. Must not lose the result.
                time.sleep(0.1)
        write(Path(folder), symbol=symbol, note=note)


def write(folder, ended=None, silent=0, **changes):
    ended = time.time() if ended is None else ended
    partial = folder.name.endswith(".partial")
    meta = dict(format=1, exchange="binance", category="SPOT", symbol="BTC/USDT", trade_symbol="BTCUSDT",
                production=True, feed="test", started=int((ended-60)*1e6), ended=None if partial else int(ended*1e6),
                status="recording" if partial else "complete", stopped_by=None if partial else "time",
                gaps=[dict(start=int((ended-10)*1e6), end=None if partial else int((ended-8)*1e6), reason="x")],
                board_rows=3, trade_rows=1, note=None)
    meta.update(changes)
    folder.mkdir(parents=True)
    (folder/"board.parquet").write_bytes(b"x"*1000)
    (folder/"meta.json").write_text(json.dumps(meta), encoding="utf-8")
    last = time.time() - silent
    os.utime(folder/"meta.json", (last, last))
    return folder


class Boards(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(rbot.set_data_root, os.path.dirname(rbot.get_data_root()))
        rbot.set_data_root(self.tmp.name)
        self.root = Path(rbot.get_data_root())/"CAPTURES"/"board"
        fake = patch.object(rbot, "Binance", Recorder)
        fake.start()
        self.addCleanup(fake.stop)
        Recorder.error, Recorder.interrupt, Recorder.calls = None, False, []

    def rows(self):
        return {row["capture_id"]: row for row in list_board_captures()["items"]}

    def test_capture(self):
        self.assertEqual(list_board_captures()["items"], [])
        self.assertFalse(self.root.exists(), "reading creates nothing")
        fake = uuid.uuid4().hex  # Not written here, because CI looks for keys in the source.
        with patch.dict(os.environ, BINANCE_API_SECRET=fake):
            row = capture_board("binance", "BTC/USDT", 60, "before the news " + fake)
        self.assertRegex(row["capture_id"], r"^binance-spot-BTCUSDT-\d{8}T\d{6}Z$")
        self.assertEqual((row["status"], row["seconds"], row["gaps"], row["gap_seconds"]), ("complete", 60, 1, 2))
        self.assertTrue(row["note"].startswith("before the news"))
        self.assertNotIn(fake, row["note"])
        self.assertEqual(list(self.rows()), [row["capture_id"]])
        self.assertEqual(sorted(p.name for p in Path(rbot.get_data_root()).iterdir()), ["CAPTURES"])

    def test_every_exchange(self):
        for exchange, name, symbol in (("binance", "Binance", "BTC/USDT"), ("bitbank", "Bitbank", "BTC/JPY"),
                                       ("bybit", "Bybit", "BTC/USDT:USDT"),
                                       # The catalog does not know whether these are active.
                                       ("hyperliquid", "Hyperliquid", "BTC/USDC:USDC")):
            with patch.object(rbot, name, Recorder):
                self.assertTrue(capture_board(exchange, symbol)["capture_id"].startswith(exchange + "-"))
        closed = next(s for s in rbot.MarketCatalog.symbols("binance", "spot", False)
                      if rbot.MarketCatalog.market("binance", s).active is False)
        with self.assertRaisesRegex(ValueError, "MARKET_IS_NOT_ACTIVE"):
            capture_board("binance", closed)

    def test_bad_requests_record_nothing(self):
        for args, code in ((("kraken", "BTC/USDT"), "UNKNOWN_MARKET"), (("binance", "../x"), "UNKNOWN_MARKET"),
                           (("binance", "BTC/USDT", 0), "SECONDS"), (("binance", "BTC/USDT", 3601), "SECONDS"),
                           (("binance", "BTC/USDT", True), "SECONDS"), (("binance", "BTC/USDT", 1, "x"*501), "NOTE")):
            with self.assertRaisesRegex(ValueError, code):
                capture_board(*args)
        with patch.object(boards, "MIN_FREE_BYTES", 1 << 62), self.assertRaisesRegex(ValueError, "DISK_SPACE"):
            capture_board("binance", "BTC/USDT")
        self.assertEqual(Recorder.calls, [])
        Recorder.error = "cannot start the capture"
        with self.assertRaisesRegex(ValueError, "CAPTURE_FAILED: cannot start"):
            capture_board("binance", "BTC/USDT")

    @unittest.skipIf(os.name == "nt", "Windows cannot send itself Ctrl-C this way")
    def test_interrupt(self):
        before = signal.getsignal(signal.SIGINT)
        Recorder.interrupt = True
        self.assertEqual(capture_board("binance", "BTC/USDT")["status"], "complete")
        self.assertIs(signal.getsignal(signal.SIGINT), before)

    def test_a_killed_recorder_is_told_from_a_running_one(self):
        now = time.time()
        write(self.root/"done", now)
        write(self.root/"killed.partial", now-300, silent=300)
        write(self.root/"running.partial", now)
        (self.root/"empty.partial").mkdir()
        write(self.root/"broken").joinpath("meta.json").write_text("{")
        (self.root/"note.txt").write_text("not a capture")
        rows = self.rows()
        self.assertEqual({k: r["status"] for k, r in rows.items()}, dict(
            done="complete", killed="interrupted", running="recording", empty="unreadable", broken="unreadable"))
        # Known until the last write. The open gap counts up to it.
        self.assertAlmostEqual(rows["killed"]["seconds"], 60, delta=1)
        self.assertAlmostEqual(rows["killed"]["gap_seconds"], 10, delta=1)
        self.assertIsNone(rows["running"]["expires"])
        with self.assertRaisesRegex(ValueError, "CAPTURE_IS_RECORDING"):
            delete_board_captures(["done", "running"], True)
        with self.assertRaisesRegex(ValueError, "UNREADABLE"):
            keep_board_capture("broken")
        self.assertTrue((self.root/"done").exists(), "all or nothing")
        page = list_board_captures(limit=2)
        self.assertEqual((len(page["items"]), page["next_offset"]), (2, 2))

    def test_expiry(self):
        old = time.time() - 8*DAY
        write(self.root/"old", old)
        write(self.root/"old-killed.partial", old, silent=8*DAY)
        write(self.root/"old-kept", old)
        write(self.root/"old-notebook", old).joinpath("my.ipynb").write_text("{}")
        # Looks like a temporary file of the recorder, but is a folder of the user.
        (write(self.root/"old-backup", old)/".tmpbackup").mkdir()
        (self.root/"old-backup"/".tmpbackup"/"important.txt").write_text("mine")
        write(self.root/"young", time.time()-6*DAY)
        (self.root/"empty.partial").mkdir()
        self.assertTrue(self.rows()["old"]["expired"])
        kept = keep_board_capture("old-kept")
        self.assertEqual((kept["keep"], kept["expires"], kept["expired"]), (True, None, False))
        self.assertEqual(len(self.rows()), 7, "listing deletes nothing")
        row = capture_board("binance", "BTC/USDT")
        self.assertEqual(sorted(row["deleted_expired"]), ["old", "old-killed"])
        self.assertEqual(set(self.rows()), {"old-kept", "old-notebook", "old-backup", "young", "empty", row["capture_id"]})

    def test_keep_does_not_revive_a_killed_capture(self):
        write(self.root/"killed.partial", time.time()-300, silent=300)
        self.assertEqual(keep_board_capture("killed")["status"], "interrupted")

    def test_a_recorder_that_goes_on_does_not_undo_keep(self):
        # A computer that slept looks like a killed recorder. The recorder then writes its own meta.json.
        for name, silent in (("slept", 300), ("running", 0)):
            folder = write(self.root/(name+".partial"), silent=silent)
            before = (folder/"meta.json").read_bytes()
            self.assertTrue(keep_board_capture(name)["keep"])
            self.assertEqual((folder/"meta.json").read_bytes(), before, "only the recorder writes it")
            done = write(self.root/"other", time.time()-8*DAY)
            (done/"meta.json").replace(folder/"meta.json")
            folder.rename(self.root/name)
            boards.shutil.rmtree(done)
            row = self.rows()[name]
            self.assertEqual((row["status"], row["keep"], row["expired"]), ("complete", True, False))

    def test_a_damaged_capture_does_not_hide_the_others(self):
        write(self.root/"good")
        for number, started in enumerate((10**100, 1e400, -1e30, None, "x", [])):
            write(self.root/str(number), started=started)
        rows = self.rows()
        self.assertEqual(rows.pop("good")["status"], "complete")
        self.assertEqual({row["status"] for row in rows.values()}, {"unreadable"})
        write(self.root/"gap", gaps=[dict(start=1e400, end=1, reason="x")])
        write(self.root/"rows", board_rows=float("nan"))
        rows = list_board_captures()
        json.dumps(rows, allow_nan=False)  # The command prints it this way.
        self.assertEqual({row["status"] for row in rows["items"] if row["capture_id"] in ("gap", "rows")}, {"unreadable"})
        self.assertEqual(capture_board("binance", "BTC/USDT")["status"], "complete")

    def test_a_capture_without_a_note_field(self):
        folder = write(self.root/"a")
        meta = json.loads((folder/"meta.json").read_text())
        del meta["note"]
        (folder/"meta.json").write_text(json.dumps(meta))
        row = self.rows()["a"]
        self.assertEqual((row["status"], row["note"]), ("complete", None))
        self.assertTrue(keep_board_capture("a")["keep"])

    def test_keep_waits_for_the_deletion_of_expired_captures(self):
        write(self.root/"old", time.time()-8*DAY)
        answers = []
        def keep():
            try:
                answers.append(keep_board_capture("old"))
            except ValueError as exc:
                answers.append(str(exc))
        other = threading.Thread(target=keep)
        remove = boards.shutil.rmtree
        def slow(folder, *args, **kwargs):  # All checks are done. Now somebody wants to keep it.
            other.start()
            other.join(0.5)
            self.assertEqual(answers, [], "must not say that it is kept")
            remove(folder, *args, **kwargs)
        with patch.object(boards.shutil, "rmtree", slow):
            self.assertEqual(capture_board("binance", "BTC/USDT")["deleted_expired"], ["old"])
        other.join(10)
        self.assertRegex(answers[0], "UNKNOWN_CAPTURE")

    def test_a_living_recorder_loses_nothing(self):
        # The computer slept for days: by its files the recorder looks killed, but it goes on.
        write(self.root/"slept.partial", time.time()-8*DAY, silent=8*DAY)
        with boards._recording("slept"):
            self.assertTrue(self.rows()["slept"]["expired"])
            with self.assertRaisesRegex(ValueError, "CAPTURE_IS_RECORDING"):
                delete_board_captures(["slept"], True)
            self.assertEqual(capture_board("binance", "BTC/USDT")["deleted_expired"], [])
            self.assertIn("slept", self.rows())
        # A killed one leaves its lock file, but not the lock.
        code = "import os,sys,rbot; rbot.set_data_root(sys.argv[1]); from rbot.ai import boards\n" \
               "with boards._recording('slept'): os._exit(9)"
        done = subprocess.run([sys.executable, "-I", "-c", code, self.tmp.name], capture_output=True, timeout=120)
        self.assertEqual(done.returncode, 9)
        self.assertTrue((self.root/"slept.lock").exists())
        self.assertTrue(delete_board_captures(["slept"], True)["deleted"])
        self.assertEqual([p.name for p in self.root.iterdir() if p.is_file()], [".lock"])

    def test_the_recorder_holds_its_lock(self):
        class Asleep(Recorder):
            def _capture_board(self, symbol, folder, seconds, note=None):
                name = Path(folder).name
                write(Path(folder + ".partial"), silent=300)
                try:
                    delete_board_captures([name], True)
                except ValueError as exc:
                    found.append(str(exc))
                Path(folder + ".partial").rename(folder)
        found = []
        with patch.object(rbot, "Binance", Asleep):
            capture_board("binance", "BTC/USDT")
        self.assertEqual(found, ["CAPTURE_IS_RECORDING"])

    def test_delete(self):
        for name in "abc":
            write(self.root/name)
        outside = write(Path(self.tmp.name)/"outside")
        if os.name != "nt":
            (self.root/"link").symlink_to(outside, target_is_directory=True)
        asked = delete_board_captures(["a", "b", "a"])
        self.assertEqual((asked["deleted"], len(asked["items"])), (False, 2))
        self.assertGreater(asked["total_bytes"], 2000)
        self.assertEqual(set(self.rows()), set("abc"))
        for bad in (["a", "nothing"], ["../../../outside"], ["link"], [""], [".."], [], "a"):
            with self.assertRaises(ValueError):
                delete_board_captures(bad, True)
        with self.assertRaisesRegex(ValueError, "CONFIRM"):
            delete_board_captures(["a"], "false")
        self.assertEqual(set(self.rows()), set("abc"))
        self.assertTrue(delete_board_captures(["a", "b"], True)["deleted"])
        self.assertEqual(set(self.rows()), {"c"})
        self.assertTrue((outside/"meta.json").exists())

    def test_command_line(self):
        write(self.root/"a")
        def run(*args):
            return subprocess.run([sys.executable, "-I", "-m", "rbot.ai", *args], capture_output=True, text=True,
                                  timeout=120, env=dict(os.environ, RBOT_DB_ROOT=self.tmp.name))
        listed = json.loads(run("list_board_captures").stdout)
        self.assertEqual(listed["items"][0]["capture_id"], "a")
        command, = listed["suggested_commands"]
        self.assertEqual(shlex.split(command)[:2], ["rbot-ai", "capture_board"])
        self.assertEqual(json.loads(shlex.split(command)[2])["seconds"], 600)
        self.assertIn("wait for their yes. Never record, keep or delete on your own", listed["next_step"])
        # cmd.exe knows no single quotes. Its programs split the line as list2cmdline joins it.
        self.assertEqual(boards._record_command("nt"), subprocess.list2cmdline(shlex.split(command)))
        self.assertIn("cmd.exe", boards._next_step("nt"))
        self.assertNotIn("cmd.exe", boards._next_step("posix"))
        done = run("analyze_board", '{"capture_id":"b"}')
        self.assertIn("UNKNOWN_CAPTURE: call list_board_captures", done.stderr)
        done = run("delete_board_captures", '{"capture_ids":["a"]}')
        self.assertEqual(json.loads(done.stdout)["deleted"], False)
        self.assertIn('"confirm": true', done.stderr)
        done = run("keep_board_capture", '{"capture_id":"b"}')
        self.assertEqual((done.returncode, done.stdout), (2, ""))
        self.assertIn("UNKNOWN_CAPTURE", done.stderr)


def book(folder, updates, ranges, trades=(), gaps=(), seconds=10, parts=None, **changes):
    """Write a recording. An update is (second, seq, snapshot, [(side, price, size)]). The number of
    decimals is 1 for prices and 2 for sizes. parts: split the updates after these, as a killed recorder does."""
    start = 1_767_225_600_000_000  # 2026-01-01T00:00:00Z
    at = lambda second: start + round(second*1e6)
    scale = dict(price=1, size=2)
    def save(name, some, some_ranges, some_trades, own):
        p, q = 10**own["price"], 10**own["size"]
        levels = [(at(t), s, full, side, round(price*p), round(size*q))
                  for t, s, full, rows in some for side, price, size in rows]
        for table, columns, data in (
                ("board", ("recv_time", "seq", "snapshot", "side", "price", "size"), levels),
                ("ranges", ("recv_time", "seq", "bid_to", "ask_to"),
                 [(at(t), s, None if b is None else round(b*p), None if a is None else round(a*p)) for t, s, b, a in some_ranges]),
                ("trades", ("recv_time", "side", "price", "size"),
                 [(at(t), side, round(price*p), round(size*q)) for t, side, price, size in some_trades])):
            kinds = {c: pl.Boolean if c == "snapshot" else pl.Int64 for c in columns}
            pl.DataFrame(data, schema=kinds, orient="row").write_parquet(folder/(table+name+".parquet"))
    write(folder, started=start, scale=scale, parts=[], gaps=[
        dict(start=at(a), end=None if b is None else at(b), reason="x") for a, b in gaps], **changes)
    meta = json.loads((folder/"meta.json").read_text())
    meta["ended"] = None if parts else at(seconds)
    (folder/"meta.json").write_text(json.dumps(meta))
    if parts is None:
        save("", updates, ranges, trades, scale)
        return folder
    # Each part has as few decimals as its own values need.
    meta["parts"] = [scale, dict(price=0, size=1)]
    (folder/"meta.json").write_text(json.dumps(meta))
    old = time.time()-300
    os.utime(folder/"meta.json", (old, old))
    save("-00000", updates[:parts], ranges, trades, scale)
    save("-00001", updates[parts:], [], [], meta["parts"][1])
    (folder/"board-00002.parquet").write_bytes(b"cut off while it was written")
    return folder


# The middle price is 1000 while both sides are complete, so 1 bp is 0.1.
FULL = [(0, 999.5, 1), (0, 999, 2), (0, 995, 4), (0, 900, 50), (1, 1000.5, 1), (1, 1001, 1), (1, 1006, 8)]


class Analysis(unittest.TestCase):
    setUp = Boards.setUp

    def test_by_hand(self):
        book(self.root/"a", [
            (0, 1, True, FULL),
            # For the last 4 of 10 seconds the best ask is gone: middle 1000.25, spread 1.5.
            (6, 2, False, [(1, 1000.5, 0)]),
        ], [(0, 1, 995, None)], trades=[(1, 0, 1000.5, .25), (1, 1, 999.5, .5), (7, 0, 1001, 1)])
        r = analyze_board("a", order_sizes=[1, 3, 10, 1000], interval_sec=5)
        self.assertEqual((r["start"], r["end"]), ("2026-01-01T00:00:00Z", "2026-01-01T00:00:10Z"))
        self.assertEqual(r["coverage"], dict(seconds=10, book_share=1, book_updates=2, gaps=0, gap_seconds=0, one_sided_seconds=0))
        # 1/1000 and 1.5/1000.25
        self.assertEqual(r["spread_bp"], dict(median=10, p90=14.996, p99=14.996))
        # Bids are known down to 995: 50 bp from 1000, 5.25/1000.25 from the later middle. All asks are known.
        self.assertEqual(r["reach_bp"]["bid"], dict(min=50, median=50, max=52.487, whole_side_known_share=0))
        self.assertEqual(r["reach_bp"]["ask"], dict(min=None, median=None, max=None, whole_side_known_share=1))
        depth = {d["within_bp"]: d for d in r["depth"]}
        # 5 bp is 999.5. From 1000.25 that is 7.5 bp away.
        self.assertEqual(depth[1]["bid"], dict(median=0, p10=0, known_share=1))
        self.assertEqual(depth[5]["bid"], dict(median=1, p10=0, known_share=1))
        self.assertEqual(depth[5]["ask"], dict(median=1, p10=0, known_share=1))
        self.assertEqual(depth[10]["bid"], dict(median=3, p10=1, known_share=1))
        self.assertEqual(depth[10]["ask"], dict(median=2, p10=1, known_share=1))
        self.assertEqual(depth[50]["bid"], dict(median=7, p10=3, known_share=1))
        # 100 bp ends at 990, and nobody knows what is there. The order at 900 must not count anywhere.
        self.assertEqual(depth[100]["bid"], dict(median=None, p10=None, known_share=0))
        self.assertEqual(depth[100]["ask"], dict(median=10, p10=9, known_share=1))
        self.assertEqual(depth[100]["imbalance"], dict(median=None, p10=None, p90=None))
        # (3-2)/5 for 6 seconds, (1-1)/2 for 4
        self.assertEqual(depth[10]["imbalance"], dict(median=.2, p10=0, p90=.2))
        self.assertEqual(depth[1]["imbalance"], dict(median=None, p10=None, p90=None))
        one, three, ten, huge = r["impact"]
        self.assertEqual(one["buy"], dict(median_bp=5, p90_bp=7.498, filled_share=1))  # 1000.5, then 1001
        self.assertEqual(one["sell"], dict(median_bp=5, p90_bp=7.498, filled_share=1))
        # (1000.5 + 1001 + 1006)/3 = 1002.5, then (1001 + 2*1006)/3 = 1004.333
        self.assertEqual(three["buy"], dict(median_bp=25, p90_bp=40.823, filled_share=1))
        # (999.5 + 2*999)/3 = 999.1667
        self.assertEqual(three["sell"], dict(median_bp=8.333, p90_bp=10.831, filled_share=1))
        # 10 in asks for 6 seconds: (1000.5 + 1001 + 8*1006)/10 = 1004.95. Then only 9.
        self.assertEqual(ten["buy"], dict(median_bp=49.5, p90_bp=None, filled_share=.6))
        self.assertEqual(ten["sell"], dict(median_bp=None, p90_bp=None, filled_share=0))
        self.assertEqual(huge["buy"]["filled_share"], 0)
        self.assertEqual(r["traded"], dict(trades=3, bought=1.25, sold=.5))
        self.assertEqual(r["series"], [
            dict(start="2026-01-01T00:00:00Z", seconds=5, book_share=1, middle=1000, spread_bp=10,
                 bid_within_10bp=3, ask_within_10bp=2, trades=2, bought=.25, sold=.5),
            dict(start="2026-01-01T00:00:05Z", seconds=5, book_share=1, middle=1000.25, spread_bp=14.996,
                 bid_within_10bp=1, ask_within_10bp=1, trades=1, bought=1, sold=0)])
        self.assertEqual(json.loads(json.dumps(r, allow_nan=False)), r)

    def test_time_counts_not_updates(self):
        # 100 updates within the first tenth of a second, then nothing.
        book(self.root/"a", [(0, 1, True, FULL)] + [
            (i/1000, i+1, False, [(0, 999.5, 1 if i == 100 else 90)]) for i in range(1, 101)], [(0, 1, None, None)])
        self.assertEqual(analyze_board("a")["depth"][2]["bid"], dict(median=1, p10=1, known_share=1))

    def test_gap(self):
        after = [(0, 989.5, 1), (1, 990.5, 1)]
        book(self.root/"a", [
            (0, 1, True, FULL),
            (1, 2, False, [(0, 999.5, 5)]),
            (4, 3, True, after),  # Nothing of the old book may be left.
        ], [(0, 1, None, None), (4, 3, 980, 1000)], gaps=[(2, 4), (9, 10)])
        r = analyze_board("a", interval_sec=1)
        self.assertEqual(r["coverage"], dict(seconds=10, book_share=.7, book_updates=3, gaps=2, gap_seconds=3, one_sided_seconds=0))
        self.assertEqual([s["book_share"] for s in r["series"]], [1, 1, 0, 0, 1, 1, 1, 1, 1, 0])
        self.assertEqual([s["middle"] for s in r["series"]], [1000, 1000, None, None] + [990]*5 + [None])
        self.assertEqual(r["series"][2]["bid_within_10bp"], None)
        depth = {d["within_bp"]: d["bid"] for d in r["depth"]}
        self.assertEqual(depth[50], dict(median=1, p10=1, known_share=1))
        self.assertEqual(depth[500]["known_share"], round(2/7, 4), "980 is 101 bp away")
        # A period inside begins with the book of that moment.
        part = analyze_board("a", "2026-01-01T00:00:01.500Z", "2026-01-01T00:00:02")
        self.assertEqual((part["start"], part["end"]), ("2026-01-01T00:00:01.500000Z", "2026-01-01T00:00:02Z"))
        self.assertEqual(part["series"][0]["start"], part["start"])
        self.assertEqual(analyze_board("a", part["start"], part["end"]), part)
        self.assertEqual((part["coverage"]["seconds"], part["depth"][2]["bid"]["median"]), (.5, 5))
        part = analyze_board("a", "2026-01-01T00:00:02.5Z", "2026-01-01T00:00:03Z")
        self.assertEqual((part["coverage"]["book_share"], part["spread_bp"]["median"]), (0, None))
        self.assertEqual(part["depth"][2]["bid"], dict(median=None, p10=None, known_share=0))

    def test_repeated_full_books_change_nothing(self):
        updates = [(0, 1, True, FULL), (2, 2, False, [(1, 1000.5, 3)]), (5, 4, False, [(1, 1001, 0)])]
        now = [(s, p, 3 if p == 1000.5 else q) for s, p, q in FULL]
        book(self.root/"a", updates, [(0, 1, 995, 1006)])
        book(self.root/"b", updates[:2] + [(3, 3, True, now)] + updates[2:], [(0, 1, 995, 1006)])
        for args in ((), ("2026-01-01T00:00:04Z",)):
            a, b = (analyze_board(name, *args, order_sizes=[2]) for name in "ab")
            a.pop("capture"), b.pop("capture")
            a["coverage"].pop("book_updates"), b["coverage"].pop("book_updates")
            self.assertEqual(a, b)

    def test_one_side_empty(self):
        book(self.root/"a", [(0, 1, True, FULL), (4, 2, False, [(0, p, 0) for s, p, _ in FULL if s == 0]),
                             (5, 3, False, [(0, 999.5, 1)])], [(0, 1, None, None)])
        r = analyze_board("a", order_sizes=[2])
        self.assertEqual((r["coverage"]["book_share"], r["coverage"]["one_sided_seconds"]), (.9, 1))
        self.assertEqual(r["impact"][0]["sell"]["filled_share"], round(4/9, 4))

    def test_too_thin_for_the_order_is_the_highest_cost_on_both_sides(self):
        # 2 on each side for 6 seconds, then 1.
        book(self.root/"a", [(0, 1, True, [(0, 999, 2), (1, 1001, 2)]),
                             (6, 2, False, [(0, 999, 1), (1, 1001, 1)])], [(0, 1, None, None)])
        size, = analyze_board("a", order_sizes=[2])["impact"]
        self.assertEqual(size["buy"], dict(median_bp=10, p90_bp=None, filled_share=.6))
        self.assertEqual(size["sell"], size["buy"])

    def test_an_order_of_exactly_the_whole_book(self):
        # As floats 0.07 * 100 is more than 7, and 0.29 * 100 less than 29.
        for name, size in (("a", .07), ("b", .29), ("c", 1.1)):
            book(self.root/name, [(0, 1, True, [(0, 999, size), (1, 1001, size)])], [(0, 1, None, None)])
            exact, more = analyze_board(name, order_sizes=[size, size + .0001])["impact"]
            for side in ("buy", "sell"):
                self.assertEqual(exact[side], dict(median_bp=10, p90_bp=10, filled_share=1), size)
                self.assertEqual(more[side], dict(median_bp=None, p90_bp=None, filled_share=0), size)

    def test_updates_are_those_received_in_the_period(self):
        book(self.root/"a", [(0, 1, True, FULL), (2, 2, False, [(0, 999.5, 5)]), (2, 3, False, [(0, 999.5, 6)])],
             [(0, 1, None, None)])
        for period, share, updates in (((None, None), 1, 3), (("01", "03"), 1, 2), (("03", None), 1, 0)):
            start, end = (t and "2026-01-01T00:00:%sZ" % t for t in period)
            covered = analyze_board("a", start, end)["coverage"]
            self.assertEqual((covered["book_share"], covered["book_updates"]), (share, updates), period)

    def test_killed_recorder(self):
        whole = [(0, 1, True, FULL), (6, 2, False, [(0, 999, 3.5)]), (8, 3, False, [(1, 1001, 0)])]
        # The recorder saves all tables together, so the last trade shows that the book had not changed.
        tape = [(1, 0, 1000.5, 1), (9, 1, 999.5, .5)]
        book(self.root/"a", whole, [(0, 1, 995, 1006)], tape, seconds=9.000001)
        book(self.root/"b.partial", whole, [(0, 1, 995, 1006)], tape, parts=1)
        a, b = analyze_board("a", order_sizes=[2]), analyze_board("b", order_sizes=[2])
        self.assertEqual((a.pop("capture")["status"], b.pop("capture")["status"]), ("complete", "interrupted"))
        self.assertEqual(a, b, "the parts have other numbers of decimals")
        self.assertEqual(b["traded"], dict(trades=2, bought=1, sold=.5))

    def test_refusals(self):
        book(self.root/"a", [(0, 1, True, FULL)], [(0, 1, None, None)])
        write(self.root/"now.partial")
        write(self.root/"cut.partial", silent=300, parts=[])
        for args, code in ((("../a",), "UNKNOWN_CAPTURE"), (("now",), "RECORDING"), (("cut",), "EMPTY"),
                           (("a", "yesterday"), "PERIOD"), (("a", 5), "PERIOD"),
                           (("a", "2026-01-01T00:00:10Z"), "PERIOD"), (("a", None, "2025-01-01"), "PERIOD"),
                           (("a", None, None, [0]), "SIZES"), (("a", None, None, [1]*11), "SIZES"),
                           (("a", None, None, [float("nan")]), "SIZES"), (("a", None, None, ["1"]), "SIZES"),
                           (("a", None, None, None, 0), "INTERVAL")):
            with self.assertRaisesRegex(ValueError, code):
                analyze_board(*args)
        book(self.root/"long", [(0, 1, True, FULL)], [(0, 1, None, None)], seconds=201)
        with self.assertRaisesRegex(ValueError, "INTERVAL_TOO_SHORT"):
            analyze_board("long", interval_sec=1)
        self.assertEqual(len(analyze_board("long", "2026-01-01T00:00:01Z", interval_sec=1)["series"]), 200)

    def test_a_study_holds_these_days_back(self):
        book(self.root/"a", [(0, 1, True, FULL)], [(0, 1, None, None)])
        self.assertNotIn("held_back_by_study", analyze_board("a"))
        with patch.object(rbot.runs, "holdout_notes", return_value=[dict(message="x")]) as asked:
            self.assertEqual(analyze_board("a")["held_back_by_study"], [dict(message="x")])
            self.assertIn("BTC/USDT", str(asked.call_args[0][0]))
            # The period begins with a book from before it, whose prices are used too.
            analyze_board("a", "2026-01-01T00:00:04Z", "2026-01-01T00:00:06Z")
            begin = 1_767_225_600_000_000
            self.assertEqual(asked.call_args[0][1:], (begin, begin + 6_000_000))


if __name__ == "__main__":
    unittest.main()
