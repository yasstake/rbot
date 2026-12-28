"""Commands for order book captures, without a network."""
import json
import os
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

import rbot
os.environ["RBOT_PUBLIC_ONLY"] = "1"
from rbot.ai import boards
from rbot.ai.boards import capture_board, delete_board_captures, keep_board_capture, list_board_captures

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
        self.assertEqual(json.loads(run("list_board_captures").stdout)["items"][0]["capture_id"], "a")
        done = run("delete_board_captures", '{"capture_ids":["a"]}')
        self.assertEqual(json.loads(done.stdout)["deleted"], False)
        self.assertIn('"confirm": true', done.stderr)
        done = run("keep_board_capture", '{"capture_id":"b"}')
        self.assertEqual((done.returncode, done.stdout), (2, ""))
        self.assertIn("UNKNOWN_CAPTURE", done.stderr)


if __name__ == "__main__":
    unittest.main()
