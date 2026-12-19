import json
import tempfile
import unittest
from pathlib import Path

import ccxt
from generate import generate, normalize, step, merge, validate


def row(name, kind="spot"):
    return normalize(name, {
        "type": "spot" if kind == "spot" else "swap", "linear": kind == "linear",
        "symbol": "BTC/USDT" + (":USDT" if kind == "linear" else ""), "id": "BTCUSDT",
        "base": "BTC", "quote": "USDT", "settle": "USDT" if kind == "linear" else "",
        "active": True, "info": {"isSpotTradingAllowed": True, "lotSizeFilter": {"minOrderAmt": "5"}},
        "limits": {"amount": {"min": 0.01}, "cost": {"min": 5}},
        "precision": {"amount": 0.001, "price": 0.05}, "maker": 0, "taker": 0.001,
        "contractSize": 1 if kind == "linear" else None,
    }, ccxt.TICK_SIZE)


class Generator(unittest.TestCase):
    def test_precision(self):
        self.assertEqual(step(4, ccxt.DECIMAL_PLACES), "0.0001")
        self.assertEqual(step(5, ccxt.TICK_SIZE), "5")
        with self.assertRaises(ValueError):
            step(2, ccxt.SIGNIFICANT_DIGITS)
        with self.assertRaises(ValueError):
            step(0, ccxt.TICK_SIZE)

    def test_limits(self):
        m = row("bybit")
        self.assertEqual((m["min_size"], m["min_cost"]), ("0", "5"))
        self.assertEqual(m["price_unit"], "0.05")
        self.assertEqual(row("bybit", "linear")["symbol"], "BTC/USDT:USDT")

    def test_merge_and_retention(self):
        previous = row("binance")
        old = dict(previous, symbol="OLD/USDT", trade_symbol="OLDUSDT", active=False)
        entry = {"exchange": "binance", "markets": [previous, old], "production": {"url": "fixed"}}
        merge(entry, [dict(previous, symbol="XBT/USDT")], "test")
        self.assertEqual(entry["production"], {"url": "fixed"})
        self.assertEqual(entry["markets"][0]["aliases"], ["BTC/USDT"])
        self.assertFalse(entry["markets"][1]["active"])
        with self.assertRaises(ValueError):
            validate([previous, previous])

    def test_failed_refresh_preserves_catalog(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "exchange.json"
            before = json.dumps([{"exchange": "binance", "markets": [row("binance")]}])
            path.write_text(before)
            with self.assertRaises(ValueError):
                generate(path, ["binance"], lambda name: [], "test", source=path)
            self.assertEqual(before, path.read_text())
