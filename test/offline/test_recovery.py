"""Crash the worker at the adapter boundary. All exchange methods are local."""
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from rbot import (ExchangeConfig, ExecuteMode, Order, OrderSide, OrderStatus,
                  OrderType, Session)


def temporary_directory():
    # Markets and sessions keep their DB open, and Windows cannot delete open files.
    # The option needs Python 3.10.
    if os.name == "nt" and sys.version_info >= (3, 10):
        return tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
    return tempfile.TemporaryDirectory()


class Exchange:
    production = False
    user_stream_ready = market_stream_ready = enable_order_with_my_own_risk = True

    def __init__(self, root, venue, phase="restart"):
        self.root = root
        self.venue = venue
        self.phase = phase
        self.wire = venue != "bitbank"
        self.config = ExchangeConfig.open_exchange_market(
            venue, "BTC/USDT" if self.wire else "BTC/JPY")
        self.reads = []

    def capabilities(self, config):
        return {"client_order_id": {"supported": self.wire}}

    def get_open_orders(self, config):
        return []

    def limit_order(self, config, side, price, size, client_id):
        if self.phase == "before":
            os._exit(71)
        with (self.root / "sent").open("a") as sent:
            sent.write((client_id or "native") + "\n")
        if self.phase == "after":
            os._exit(72)
        raise AssertionError("unexpected submission")

    def cancel_order(self, config, key):
        raise TimeoutError("cancel reply missing")

    def get_order_status(self, config, key, by_client):
        self.reads.append((key, by_client))
        if not (self.root / "sent").exists():
            return None
        client = (self.root / "sent").read_text().splitlines()[0] if self.wire else ""
        return Order("spot", config.unified_symbol, 1, "42", client, OrderSide.Buy,
                     OrderType.Limit, OrderStatus.New, 100, 1)

    def start(self):
        return Session(self, self, ExecuteMode.Real, session_name="replay")


def worker(venue, phase):
    ex = Exchange(Path(os.environ["RBOT_ORDER_DIR"]), venue, phase)
    ex.start().limit_order("Buy", 100, 1)


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        directory = temporary_directory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        from unittest.mock import patch
        env = patch.dict(os.environ, RBOT_ORDER_DIR=directory.name, RBOT_ORDER_ACCOUNT="desk")
        env.start()
        self.addCleanup(env.stop)

    def crash(self, venue, phase):
        result = subprocess.run([sys.executable, "-I", __file__, venue, phase],
                                capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 71 if phase == "before" else 72, result.stderr)
        return Exchange(self.root, venue)

    def test_saved_before_send_and_manual_confirmation(self):
        ex = self.crash("bybit", "before")
        session = ex.start()
        key, = session.pending_order_ids
        self.assertIn((key, "submission_unknown"), session.order_recovery["pending"])
        self.assertIsNotNone(session.order_recovery["last_checked_us"])
        self.assertEqual(session.reconcile_orders(), [])
        with self.assertRaisesRegex(RuntimeError, "blocked"):
            session.limit_order("Sell", 101, 1)
        self.assertFalse((self.root / "sent").exists())
        with self.assertRaisesRegex(RuntimeError, "locked"):
            ex.start()
        with self.assertRaises(ValueError):
            session.resolve_pending_order(key, "not_accepted", "")
        self.assertTrue(session.order_recovery["blocked"])
        session.resolve_pending_order(key, "not_accepted", "case-123")
        del session
        self.assertFalse(ex.start().order_recovery["blocked"])
        db = sqlite3.connect(next(self.root.rglob("orders.sqlite")))
        self.addCleanup(db.close)
        stamp, reference = db.execute("SELECT at_us, reference FROM history WHERE event='manual'").fetchone()
        self.assertGreater(stamp, 0)
        self.assertIn("case-123", reference)

    def test_response_lost(self):
        for venue in ["binance", "bybit"]:
            with self.subTest(venue=venue):
                (self.root / "sent").unlink(missing_ok=True)
                ex = self.crash(venue, "after")
                session = ex.start()
                key, = (self.root / "sent").read_text().splitlines()
                self.assertEqual(ex.reads, [(key, True)])
                self.assertFalse(session.order_recovery["blocked"])
                self.assertEqual(session.buy_orders[0].order_id, "42")
                del session
                ex.reads.clear()
                session = ex.start()
                self.assertEqual(ex.reads, [("42", False)])
                self.assertFalse(session.order_recovery["blocked"])
                self.assertEqual((self.root / "sent").read_text().splitlines(), [key])
                del session

    def test_cancel_resolution_requires_confirmation(self):
        ex = self.crash("bybit", "after")
        session = ex.start()
        self.assertIsNone(session.cancel_order("42"))
        self.assertIn(("42", "pending_cancel"), session.order_recovery["pending"])
        session.resolve_pending_order("42", "cancel_failed", "case-21")
        self.assertTrue(session.order_recovery["blocked"])
        session.reconcile_orders()
        self.assertFalse(session.order_recovery["blocked"])
        self.assertIsNone(session.cancel_order("42"))
        session.resolve_pending_order("42", "closed_no_new_fills", "case-22")
        self.assertFalse(session.order_recovery["blocked"])
        self.assertEqual(session.buy_orders, [])
        with self.assertRaises(ValueError):
            session.resolve_pending_order("42", "closed_no_new_fills", "case-23")

    def test_damage_and_account_mismatch(self):
        ex = self.crash("binance", "before")
        path = next(self.root.rglob("orders.sqlite"))
        with sqlite3.connect(path) as db:
            db.execute("UPDATE identity SET owner='different'")
        with self.assertRaisesRegex(RuntimeError, "account mismatch"):
            ex.start()
        db.close()
        path.write_bytes(b"corrupt journal")
        with self.assertRaises(RuntimeError):
            ex.start()
        self.assertFalse((self.root / "sent").exists())

    def test_bitbank_never_guesses(self):
        ex = self.crash("bitbank", "after")
        session = ex.start()
        key, = session.pending_order_ids
        self.assertEqual(ex.reads, [])
        self.assertIn((key, "missing_exchange_id"), session.order_recovery["pending"])
        with self.assertRaisesRegex(RuntimeError, "blocked"):
            session.limit_order("Buy", 110, 1)
        with self.assertRaises(ValueError):
            session.resolve_pending_order(key, "link", "case-7", exchange_id="wrong")
        self.assertTrue(session.order_recovery["blocked"])
        session.resolve_pending_order(key, "link", "case-7", exchange_id="42")
        self.assertFalse(session.order_recovery["blocked"])
        del session
        session = ex.start()
        self.assertEqual(session.buy_orders[0].client_order_id, key)
        self.assertEqual((self.root / "sent").read_text().splitlines(), ["native"])


if __name__ == "__main__":
    if len(sys.argv) == 3:
        worker(*sys.argv[1:])
    else:
        unittest.main()
