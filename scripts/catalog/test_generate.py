from datetime import datetime
import json
import tempfile
import unittest
from pathlib import Path

import ccxt
from generate import changes, due_exchanges, generate, hyperliquid_price_rule, normalize, step, merge, validate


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

    def test_hyperliquid_price_rule(self):
        btc = {"symbol": "BTC/USDC:USDC", "trade_category": "linear", "size_unit": 1e-05, "price_unit": 1.0}
        self.assertEqual(hyperliquid_price_rule(btc)["price_unit"], "0.1")
        self.assertEqual(hyperliquid_price_rule(btc)["price_sig_figs"], 5)
        spot = {"symbol": "PURR/USDC", "trade_category": "spot", "size_unit": "1", "price_unit": "0.00001"}
        self.assertEqual(hyperliquid_price_rule(spot)["price_unit"], "0.00000001")
        whole = {"symbol": "X/USDC:USDC", "trade_category": "linear", "size_unit": "1.0"}
        self.assertEqual(hyperliquid_price_rule(whole)["price_unit"], "0.000001")
        with self.assertRaises(ValueError):
            hyperliquid_price_rule({"symbol": "Y", "trade_category": "linear", "size_unit": "1e-7"})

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


class Preview(unittest.TestCase):
    def test_schedule_boundary_and_clock_skew(self):
        now = datetime.fromisoformat("2026-12-19T09:00:00+09:00")
        catalog = [{"exchange": k, "catalog": {"as_of": v}} for k, v in [
            ("bybit", "2026-12-18T00:00:00+00:00"),
            ("binance", "2026-12-18T00:00:01+00:00"),
            ("bitbank", "2026-12-19T00:00:01+00:00")]]
        self.assertEqual(due_exchanges(catalog, ["binance", "bybit", "bitbank"], now, 24),
                         ["bybit", "bitbank"])
        self.assertEqual(due_exchanges([], ["binance"], now, 24), ["binance"])
        self.assertEqual(due_exchanges(catalog, ["binance"], now, 24), [])

    def test_report_preserves_source_and_distinguishes_missing(self):
        rows = [dict(row("binance"), symbol=f"X{i}/USDT", trade_symbol=f"X{i}USDT")
                for i in range(6)]
        candidate = [dict(m) for m in rows[1:]]
        candidate[0]["active"] = False
        candidate[1]["symbol"] = "NEW/USDT"
        candidate[1]["min_cost"] = None
        candidate.append(row("binance"))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "exchange.json"
            before = json.dumps([{"exchange": "binance", "markets": rows}])
            path.write_text(before)
            result = generate(path, ["binance"], lambda name: candidate, "test",
                              source=path, preview=True)
            self.assertEqual(path.read_text(), before)
            self.assertEqual(len(list(path.parent.iterdir())), 1)
        events = result["binance"]["changes"]
        self.assertEqual([e["event"] for e in events],
                         ["listed", "inactive", "renamed", "conditions", "missing"])
        self.assertEqual(events[2]["previous_symbol"], "X2/USDT")
        self.assertEqual(events[3]["fields"]["min_cost"], {"before": "5", "after": None})
        self.assertEqual(events[-1]["symbol"], "X0/USDT")

    def test_same_native_id_in_spot_and_linear(self):
        spot, linear = row("bybit"), row("bybit", "linear")
        events = list(changes([spot, linear], [dict(spot, price_unit="0.0500"),
                                               dict(linear, contract_size="2", maker_fee="-0.01")]))
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["symbol"], "BTC/USDT:USDT")
        self.assertEqual(set(events[0]["fields"]), {"contract_size", "maker_fee"})

    def test_inactive_and_reactivated(self):
        active = row("bitbank")
        inactive = dict(active, active=False)
        self.assertEqual(list(changes([inactive], [])), [])
        self.assertEqual(list(changes([], [inactive]))[0]["event"], "new_inactive")
        self.assertEqual(list(changes([inactive], [active]))[0]["event"], "reactivated")

    def test_preview_rejects_partial_fetch(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "exchange.json"
            path.write_text(json.dumps([{"exchange": "binance", "markets": [row("binance")]}]))
            with self.assertRaises(ValueError):
                generate(path, ["binance"], lambda name: [], "test", source=path, preview=True)
