"""Installed wheel integration with the real Rust archive verifier and MCP stdio."""
import asyncio
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone


import pyarrow as pa
import pyarrow.parquet as pq
import rbot
os.environ["RBOT_PUBLIC_ONLY"] = "1"
from rbot.ai import list_markets
from rbot.ai.history import (archive, interval, periods, index_history, sync, analyze_market, get_ohlcv,
                             get_data_coverage, DAY)

DATES = dict(symbol="BTC/USDT", start="2025-01-03", end="2025-01-04")


def temporary_directory():
    # Markets and sessions keep their DB open, and Windows cannot delete open files.
    # The option needs Python 3.10.
    if os.name == "nt" and sys.version_info >= (3, 10):
        return tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
    return tempfile.TemporaryDirectory()


class Local(unittest.TestCase):
    def setUp(self):
        self.tmp = temporary_directory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(rbot.set_data_root, os.path.dirname(rbot.get_data_root()))
        rbot.set_data_root(self.tmp.name)
        folder, name = archive(DATES["symbol"])
        folder.mkdir(parents=True)
        first, _ = interval(DATES["start"], DATES["end"])
        for day in range(2):
            path = folder / f"{name}-2025010{3+day}.parquet"
            times = [first+day*DAY+h*3600_000000+i for h in range(24) for i in (1,1)]
            pq.write_table(pa.table(dict(timestamp=times, order_side=["Buy","Sell"]*24,
                                         price=[float(100+i//2) for i in range(48)],
                                         size=[1.,2.]*24, id=list(map(str,range(day*48,(day+1)*48))))), path)
            path.with_suffix(".parquet.binance-spot-v2.sha256").write_text(
                hashlib.sha256(path.read_bytes()).hexdigest())
        self.path = path
        self.info = index_history(**DATES)
        self.query = dict(**DATES, dataset_id=self.info["dataset_id"])

    def test_research(self):
        from rbot.ai.research import (validate_strategy_plan, evaluate_strategy_plan,
                                      trace_order, list_runs, compare_runs)
        plan = dict(**self.query, strategy="spot_breakout_v1", split="2025-01-04",
                    lookback=2, hold_hours=2, hours_utc=list(range(24)), min_buy_pct=30,
                    capital="10000", quantity="2", fee_bps=2, slippage_bps=1,
                    min_trades=1, max_drawdown_pct=20)
        self.assertFalse(validate_strategy_plan(dict(plan,split=plan["start"]))["valid"])
        self.assertFalse(validate_strategy_plan(dict(plan,short=True))["valid"])
        self.assertFalse(validate_strategy_plan(dict(plan,max_buy_pct=30))["valid"])
        self.assertTrue(validate_strategy_plan(dict(plan,max_buy_pct=55))["valid"])
        result = evaluate_strategy_plan(plan)
        self.assertEqual(result["status"], "rejected", result)
        self.assertEqual(evaluate_strategy_plan(plan),result)
        run = result["run_id"]
        self.assertEqual(list_runs()["items"][0]["run_id"],run)
        trace = trace_order(run,"1")
        self.assertEqual([row["size"] for row in trace["items"]],["1","1"])
        blocked = evaluate_strategy_plan(dict(plan,min_buy_pct=90))
        self.assertEqual(blocked["status"], "exploratory_only")
        self.assertEqual(blocked["results"]["evaluate"]["candidate"]["order_count"],0)
        self.assertEqual(compare_runs(run,blocked["run_id"])["first_order_difference"],["1",None])
        self.assertIsNone(compare_runs(run,run)["first_order_difference"])
        capped = evaluate_strategy_plan(dict(plan,max_buy_pct=33))
        self.assertEqual(capped["results"]["evaluate"]["candidate"]["order_count"],0)

    def test_two_venues(self):
        from decimal import Decimal
        from rbot.ai.arbitrage import analyze_spread
        from rbot.ai.flow import get_ticks
        from rbot.ai.research import (validate_strategy_plan, evaluate_strategy_plan,
                                      trace_order, list_runs, compare_runs)
        first, stop = interval(DATES["start"], DATES["end"])
        dates = dict(start=DATES["start"], end=DATES["end"])
        legs = []
        for venue, symbol, base, shift in [("bitbank", "BTC/JPY", 15_000_000, 0),
                                           ("bybit", "BTC/USDT:USDT", 100_000, 1_000_000)]:
            folder, name = archive(symbol, venue)
            folder.mkdir(parents=True)
            for day in range(2):
                times = [first+day*DAY+i*5_000_000+shift for i in range(17280)]
                # Bitbank trades 0.5% higher during minutes 30-34 of every hour.
                prices = [base*(1.005 if venue == "bitbank" and i//12 % 60 in range(30, 35) else 1.0)
                          for i in range(17280)]
                pq.write_table(pa.table(dict(timestamp=times, order_side=["Buy","Sell"]*8640, price=prices,
                                             size=[0.006]*17280, id=[f"{venue}-{day}-{i}" for i in range(17280)])),
                               folder / f"{name}-2025010{3+day}.parquet")
            info = index_history(exchange=venue, symbol=symbol, **dates)
            self.assertEqual(info["verified_days"], 2, info)
            legs.append(dict(exchange=venue, symbol=symbol, dataset_id=info["dataset_id"]))
        half = first + 30*60_000000
        spread = analyze_spread(legs, **dates, from_us=half-60_000000, to_us=half+60_000000, quote_rate="150")
        low, high = spread["items"]
        self.assertAlmostEqual(float(low["mean_ratio"]), 1.0)
        self.assertAlmostEqual(float(high["high"]["ratio"]), 1.005)
        self.assertEqual(high["trades"], dict(a=12, b=12))
        self.assertEqual(high["close"]["trade_ids"], dict(a="bitbank-0-371", b="bybit-0-371"))
        # Only b trades in this window. The price of a from just before it is still valid.
        now, = analyze_spread(legs, **dates, from_us=half+500_000, to_us=half+1_500_000, quote_rate="150")["items"]
        self.assertEqual((now["trades"], now["samples"]), (dict(a=0, b=1), 1))
        self.assertEqual(now["close"]["trade_ids"], dict(a="bitbank-0-360", b="bybit-0-360"))
        now, = analyze_spread(legs, **dates, from_us=half+500_000, to_us=half+1_500_000, quote_rate="150",
                              max_price_age_us=999_999)["items"]
        self.assertEqual((now["trades"], now["samples"], now["close"]), (dict(a=0, b=1), 0, None))
        with self.assertRaisesRegex(ValueError, "STALE_DATASET"):
            analyze_spread([dict(legs[0], dataset_id="x"), legs[1]], **dates, from_us=first, to_us=first+1)
        with self.assertRaisesRegex(ValueError, "INVALID_LEGS"):
            analyze_spread(legs[:1], **dates, from_us=first, to_us=first+1)

        costs = dict(fee_bps=2, slippage_bps=1)
        plan = dict(**dates, strategy="two_venue_spread_v1", split="2025-01-04", quote_rate="150",
                    legs=[dict(leg, **costs) for leg in legs], capital="1000000", quantity="0.01",
                    lookback_min=20, entry_bps=30, exit_bps=5, hold_sec=3600, max_price_age_sec=10,
                    latency_ms=200, min_trades=10, max_drawdown_pct=20)
        self.assertEqual(validate_strategy_plan(plan)["errors"], [])
        no_rate = {k: v for k, v in plan.items() if k != "quote_rate"}
        for bad, error in [
            (no_rate, "QUOTE_RATE_REQUIRED"),
            (dict(plan, legs=plan["legs"][:1]), "INVALID_LEGS"),
            (dict(plan, legs=[plan["legs"][0]]*2, quote_rate="1"), "SAME_MARKET"),
            (dict(plan, legs=[plan["legs"][0], dict(plan["legs"][1], symbol="ETH/USDT:USDT")]), "DIFFERENT_BASE_CURRENCY"),
            (dict(plan, legs=[plan["legs"][0], dict(plan["legs"][1], dataset_id="x")]), "INCOMPLETE_OR_STALE:b"),
            (dict(plan, legs=[dict(leg, fee_bps=-1) for leg in plan["legs"]]), "invalid:fee_bps_or_slippage_bps"),
            (dict(plan, quantity="0.0000001"), "INVALID_QUANTITY:a"),
            (dict(plan, exit_bps=30), "invalid:exit_bps"),
            (dict(plan, live=True), "UNSUPPORTED_PLAN"),
        ]:
            with self.subTest(error=error):
                self.assertIn(error, validate_strategy_plan(bad)["errors"])
        result = evaluate_strategy_plan(plan)
        self.assertEqual(result["status"], "historical_criteria_met", result)
        self.assertEqual(evaluate_strategy_plan(plan), result)
        base, candidate = (result["results"]["evaluate"][k] for k in ("base", "candidate"))
        # The gap opens and closes once an hour. Each leg then reverts to flat.
        self.assertGreaterEqual(candidate["completed"], 24)
        self.assertEqual(candidate["open_size"], dict(a="0.000", b="0.000"))
        self.assertGreater(Decimal(base["net_realized"]), Decimal(candidate["net_realized"]))
        self.assertEqual(Decimal(base["fees"]), 0)
        # 0.01 needs two prints of 0.006, so one leg is open alone for a while.
        self.assertGreater(Decimal(candidate["unhedged_seconds"]), 0)
        run = result["run_id"]
        self.assertEqual(list_runs()["items"][0]["legs"], [{k: leg[k] for k in ("exchange", "symbol")} for leg in legs])
        for number, side, leg in [("1", "Sell", legs[0]), ("2", "Buy", legs[1])]:
            trace = trace_order(run, number)
            self.assertEqual((trace["order"]["side"], trace["exchange"], trace["symbol"]),
                             (side, leg["exchange"], leg["symbol"]))
            self.assertEqual([Decimal(f["size"]) for f in trace["items"]], [Decimal("0.006"), Decimal("0.004")])
            for fill in trace["items"]:
                self.assertEqual(fill["tick_side"], side)
                self.assertGreaterEqual(fill["timestamp_us"], trace["order"]["timestamp_us"]+200_000)
                tick, = get_ticks(**dates, **leg, from_us=fill["timestamp_us"], to_us=fill["timestamp_us"]+1)["items"]
                self.assertEqual(tick["trade_id"], fill["trade_id"])
        costly = evaluate_strategy_plan(dict(plan, legs=[dict(leg, fee_bps=50, slippage_bps=1) for leg in legs]))
        self.assertEqual(costly["status"], "exploratory_only")
        self.assertLess(Decimal(costly["results"]["evaluate"]["candidate"]["net_realized"]), 0)
        compared = compare_runs(run, costly["run_id"])
        self.assertIsNone(compared["first_order_difference"])
        self.assertLess(Decimal(compared["delta"]["net_realized"]), 0)
        # A size that fills in the same prints is still another order.
        smaller = evaluate_strategy_plan(dict(plan, quantity="0.009"))
        self.assertEqual(compare_runs(run, smaller["run_id"])["first_order_difference"], ["1", "1"])
        # Another spelling of the same size is not.
        same = evaluate_strategy_plan(dict(plan, quantity="0.010"))
        self.assertNotEqual(same["run_id"], run)
        self.assertIsNone(compare_runs(run, same["run_id"])["first_order_difference"])
        # The same two markets in the other order are not new data.
        swapped = evaluate_strategy_plan(dict(plan, legs=plan["legs"][::-1], quote_rate="0.006666666667"))
        self.assertEqual(swapped["status"], "exploratory_only")

    def test_unhedged_time_runs_to_the_end(self):
        from decimal import Decimal
        from rbot.ai.arbitrage import SpreadAgent
        leg = dict(fee_bps=0, slippage_bps=0)
        plan = dict(quantity="1", capital="1000", max_price_age_sec=1, legs=[leg, leg])
        for sold, expected in [(0, 7), (-1, 2)]:
            agent = SpreadAgent(plan, costs=False)
            agent.position.update(a=Decimal(1), b=Decimal(sold))
            agent.now, agent.unhedged_us = 5_000_000, 2_000_000
            self.assertEqual(Decimal(agent.report(10_000_000)["unhedged_seconds"]), expected)

    def test_observer(self):
        seen = []
        class Observer:
            def on_backtest_trade(self, trade):
                seen.append((trade.id,trade.time))
        exchange = rbot.Binance(production=True)
        market = exchange.open_market(DATES["symbol"])
        first, stop = interval(DATES["start"], DATES["end"])
        rbot.Runner().back_test(exchange=exchange,market=market,agent=Observer(),
                                start_time=first,end_time=stop-1,log_memory=False)
        self.assertEqual(len(seen),96)
        self.assertEqual(seen[0],("0",first+1))

    def test_arbitrary_intervals(self):
        from rbot.ai.history import get_ohlc
        first, stop = interval(DATES["start"], DATES["end"])
        hour = 3600_000000
        begin = first + 23*hour + 1
        query = dict(**self.query, from_us=begin, to_us=begin+3*hour+1, interval_us=2*hour)
        result = get_ohlc(**query)
        self.assertEqual(result["items"], [
            dict(from_us=begin, to_us=begin+2*hour, open="123.0", high="123.0",
                 low="100.0", close="100.0", complete=True),
            dict(from_us=begin+2*hour, to_us=query["to_us"], open="101.0", high="102.0",
                 low="101.0", close="102.0", complete=False)])
        one = get_ohlc(**query, limit=1)
        two = get_ohlc(**dict(query, from_us=one["next_from_us"]), limit=1)
        self.assertEqual(one["items"]+two["items"], result["items"])
        self.assertIsNone(two["next_from_us"])
        micro = get_ohlc(**self.query, from_us=first, to_us=first+2, interval_us=1)
        self.assertEqual(len(micro["items"]), 1)
        self.assertEqual(micro["items"][0]["from_us"], first+1)
        for width in (0, -10):
            with self.assertRaisesRegex(ValueError, "INVALID_INTERVAL"):
                get_ohlc(**self.query, interval_us=width)
        with self.assertRaisesRegex(ValueError, "INVALID_WINDOW"):
            get_ohlc(**self.query, interval_us=90, to_us=stop+1)
        seven = get_ohlcv(**self.query, seconds=7*3600)
        self.assertEqual(seven["items"][3]["volume"], "21.0")
        self.assertFalse(seven["items"][-1]["complete"])
        self.assertEqual(get_ohlcv(**self.query, seconds=37)["items"][0]["timestamp"], first)

    def test_volume_and_context(self):
        from rbot.ai.flow import get_trade_context, get_volume_bars
        ctx = get_trade_context(**self.query, trade_id="48", before=2, after=1)
        self.assertEqual(ctx["selected_index"], 2)
        self.assertEqual([r["trade_id"] for r in ctx["items"]], ["46","47","48","49"])
        self.assertEqual(get_trade_context(**self.query,trade_id="0")["selected_index"], 0)
        with self.assertRaisesRegex(ValueError, "NOT_FOUND"):
            get_trade_context(**self.query, trade_id="96")
        first, _ = interval(DATES["start"], DATES["end"])
        query = dict(**self.query, from_us=first, to_us=first+3*3600_000000)
        a = get_volume_bars(**query, volume="3.5", limit=1)
        self.assertEqual(a["items"][0]["volume"], "4.0")
        self.assertEqual(a["next_after_id"], "2")
        b = get_volume_bars(**query, volume="3.5", after_id=a["next_after_id"])
        self.assertEqual(b["items"][0]["first_id"], "3")
        self.assertEqual(b["items"][0]["volume"], "5.0")
        self.assertIsNone(b["next_after_id"])
        self.assertFalse(get_volume_bars(**query, volume="20")["items"][0]["complete"])
        for invalid in ("0", "-1", "NaN", "Infinity", "abc"):
            with self.assertRaises(ValueError):
                get_volume_bars(**query, volume=invalid)

    def test_ticks(self):
        from rbot.ai.flow import get_ticks, get_tick_bars, analyze_tick_flow
        first, _ = interval(DATES["start"], DATES["end"])
        query = dict(**self.query, from_us=first, to_us=first+3600_000000)
        bar = get_tick_bars(**query,ticks_per_bar=2)["items"][0]
        self.assertEqual((bar["duration_us"],bar["count"],bar["complete"]),(0,2,True))
        self.assertFalse(get_tick_bars(**query,ticks_per_bar=3)["items"][0]["complete"])
        a = get_ticks(**query, limit=1)
        b = get_ticks(**query, after_id=a["next_after_id"])
        self.assertEqual([a["items"][0]["side"],b["items"][0]["side"]],["Buy","Sell"])
        flow = analyze_tick_flow(**query,bucket_us=3600_000000)["items"][0]
        self.assertEqual((flow["count"],flow["delta"],flow["largest"]["trade_id"]),(2,"-1.0","1"))

    @unittest.skipUnless(hasattr(pa, "string_view"), "Arrow string_view required")
    def test_polars_string_view_ticks(self):
        from rbot.ai.flow import get_ticks
        table = pq.read_table(self.path)
        for name in ("id", "order_side"):
            column = table.schema.get_field_index(name)
            table = table.set_column(column, name, table[name].cast(pa.string_view()))
        pq.write_table(table, self.path)
        self.path.with_suffix(".parquet.binance-spot-v2.sha256").write_text(
            hashlib.sha256(self.path.read_bytes()).hexdigest())
        info = index_history(**DATES)
        _, stop = interval(DATES["start"], DATES["end"])
        begin = stop-DAY+3600_000000
        data = get_ticks(**DATES, dataset_id=info["dataset_id"],
                         from_us=begin+1, to_us=begin+3600_000001)
        self.assertEqual([t["trade_id"] for t in data["items"]], ["50","51"])

    def test_cross_day_gap(self):
        table = pq.read_table(self.path)
        table = table.set_column(4, "id", pa.array([str(i+50) for i in range(48)]))
        pq.write_table(table,self.path)
        self.path.with_suffix(".parquet.binance-spot-v2.sha256").write_text(
            hashlib.sha256(self.path.read_bytes()).hexdigest())
        info = index_history(**DATES)
        self.assertEqual(info["days"][1]["status"],"cross_day_id_gap")
        with self.assertRaisesRegex(ValueError,"INCOMPLETE_DATA"):
            get_ohlcv(**DATES,dataset_id=info["dataset_id"])

    def test_suggested_commands(self):
        self.assertEqual((self.info["suggested_commands"], self.info["needs_review"]), ([], []))
        query = dict(symbol="BTC/USDT", start="2025-01-01", end="2025-01-05")
        info = get_data_coverage(**query)
        self.assertEqual(info["needs_review"], [])
        self.assertEqual([(c["action"], c["start"], c["end"]) for c in info["suggested_commands"]],
                         [("sync", "2025-01-01", "2025-01-02"), ("sync", "2025-01-05", "2025-01-05")])
        self.assertEqual(info["suggested_commands"][0]["command"],
                         "rbot-ai sync '" + json.dumps(dict(exchange="binance", symbol="BTC/USDT",
                                                            start="2025-01-01", end="2025-01-02")) + "'")
        before = info["dataset_id"]
        self.path.touch()
        os.utime(self.path, ns=(self.path.stat().st_mtime_ns + 10**9,)*2)
        info = get_data_coverage(**query)
        self.assertEqual(info["suggested_commands"][1],
                         dict(action="index_history", start="2025-01-04", end="2025-01-04",
                              command=info["suggested_commands"][1]["command"]))
        self.assertNotEqual(info["dataset_id"], before)
        index = self.path.with_suffix(".index.json")
        index.write_text(json.dumps(dict(status="unverified")))
        os.utime(index, ns=(self.path.stat().st_mtime_ns + 10**9,)*2)
        info = get_data_coverage(**query)
        self.assertEqual(info["needs_review"], ["20250104"])
        self.assertEqual(len(info["suggested_commands"]), 2)
        self.assertIn("Show suggested_commands to the user", info["next_step"])
        self.assertNotIn("next_step", self.info)

    def test_end_day_is_included(self):
        first = 1735862400_000000  # 2025-01-03 00:00 UTC
        self.assertEqual(interval("2025-01-03", "2025-01-04"), (first, first+2*DAY))
        self.assertEqual(interval("2025-01-03", "2025-01-03"), (first, first+DAY))
        self.assertEqual((self.info["start"], self.info["end"]), (DATES["start"], DATES["end"]))
        self.assertEqual([d["date"] for d in index_history(**dict(DATES, end=DATES["start"]))["days"]], ["20250103"])
        now = datetime.now(timezone.utc).date()
        interval((now-timedelta(days=366)).isoformat(), (now-timedelta(days=1)).isoformat())
        for start, end in [("2025-01-03", "2025-01-02"), ("2025-01-03", "20250104"),
                           ((now-timedelta(days=1)).isoformat(), now.isoformat()),
                           ((now-timedelta(days=367)).isoformat(), (now-timedelta(days=1)).isoformat())]:
            with self.assertRaises(ValueError):
                interval(start, end)
        # The split day is the first evaluation day and may be the last day.
        plan = dict(start="2025-01-03", split="2025-01-04", end="2025-01-04")
        self.assertEqual(periods(plan), (first, first+DAY, first+2*DAY))
        for split in ("2025-01-03", "2025-01-05"):
            with self.assertRaises(ValueError):
                periods(dict(plan, split=split))

    def test_runs_saved_with_exclusive_end(self):
        import sqlite3
        from rbot.ai.research import (database, evaluate_strategy_plan, list_runs, read_run)
        plan = dict(**self.query, strategy="spot_breakout_v1", split="2025-01-04",
                    lookback=2, hold_hours=2, hours_utc=list(range(24)), min_buy_pct=30,
                    capital="10000", quantity="2", fee_bps=2, slippage_bps=1,
                    min_trades=1, max_drawdown_pct=20)
        run = evaluate_strategy_plan(plan)["run_id"]
        with sqlite3.connect(database()) as db:
            row = db.execute("SELECT symbol,start,end,report FROM runs").fetchone()
            self.assertEqual(row[1:3], ("2025-01-03", "2025-01-05"))
            # Rewrite it the way the previous version saved the same period.
            old = json.loads(row[3])
            del old["end_inclusive"]
            old["plan"]["end"] = "2025-01-05"
            db.execute("UPDATE runs SET id='old',report=?", (json.dumps(old),))
        self.assertEqual(read_run("old")["plan"], plan)
        self.assertEqual([(r["start"], r["end"]) for r in list_runs()["items"]], [("2025-01-03", "2025-01-04")])
        again = evaluate_strategy_plan(plan)
        self.assertEqual((again["run_id"], again["status"]), (run, "exploratory_only"))
        with sqlite3.connect(database()) as db:
            # A run that ended the day before the split does not touch this evaluation.
            db.execute("DELETE FROM runs WHERE id<>'old'")
            db.execute("UPDATE runs SET start='2025-01-02',end='2025-01-04'")
        self.assertEqual(evaluate_strategy_plan(plan)["status"], "rejected")

    def test_storage(self):
        from rbot.ai.storage import get_storage_info
        root = rbot.get_data_root()
        market = os.path.dirname(os.path.dirname(self.path))
        def write(name, size):
            os.makedirs(os.path.dirname(os.path.join(root, name)), exist_ok=True)
            with open(os.path.join(root, name), "wb") as f:
                f.write(b"x"*size)
        before = get_storage_info()
        self.assertEqual((before["data_root"], before["exists"]), (root, True))
        self.assertGreater(before["disk_free_bytes"], 0)
        row, = before["items"]
        self.assertEqual((row["exchange"], row["category"], row["trade_symbol"], row["production"], row["path"]),
                         ("binance", "spot", "BTCUSDT", True, str(market)))
        self.assertEqual((row["archive_days"], row["first_day"], row["last_day"]), (2, "20250103", "20250104"))
        size = sum(os.path.getsize(os.path.join(d, f)) for d, _, names in os.walk(root) for f in names)
        self.assertEqual(before["total_bytes"], size)
        write(str(self.path)+".1.bak", 7)
        write("BYBIT/linear/BTCUSDT/TEST/linear-BTCUSDT.db", 1_000_000)
        write("BYBIT/linear/BTCUSDT/TEST/linear-BTCUSDT.db-wal", 500)
        write("ai-research.sqlite", 30)
        info = get_storage_info()
        self.assertEqual({k: info["bytes"][k]-before["bytes"][k] for k in info["bytes"]},
                         dict(archive=0, database=1_000_500, backup=7, other=30))
        self.assertEqual(info["total_bytes"], before["total_bytes"]+1_000_537)
        # Largest first, one page at a time.
        self.assertEqual([r["exchange"] for r in info["items"]], ["bybit", "binance"])
        self.assertEqual((info["items"][0]["production"], info["items"][0]["first_day"]), (False, None))
        self.assertEqual(info["items"][1]["archive_days"], 2)
        first = get_storage_info(limit=1)
        self.assertEqual((first["items"], first["next_offset"]), (info["items"][:1], 1))
        with temporary_directory() as empty:
            rbot.set_data_root(os.path.join(empty, "unused"))
            info = get_storage_info()
            self.assertEqual((info["exists"], info["total_bytes"], info["items"]), (False, 0, []))
            self.assertFalse(os.path.exists(rbot.get_data_root()))

    def test_history(self):
        self.assertEqual(self.info["verified_days"], 2)
        self.assertEqual(sync(**DATES)["dataset_id"], self.query["dataset_id"])
        self.assertEqual(get_ohlcv(**self.query,limit=1)["items"][0]["volume"],"3.0")
        result = analyze_market(**self.query, timezone_name="Asia/Tokyo")
        self.assertEqual(sum(r["count"] for r in result["items"] if r["weekend"]),33)
        self.assertEqual(analyze_market(**self.query,price_step=100)["items"][0]["volume"],"144.0")
        self.path.write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError,"STALE_DATASET"):
            get_ohlcv(**self.query)

    def test_venue_archives(self):
        import gzip
        import io
        from unittest.mock import patch
        from rbot.ai.flow import get_ticks, get_trade_context
        from rbot.ai.history import get_ohlc
        from rbot.ai.research import evaluate_strategy_plan, list_runs

        first, stop = interval(DATES["start"], DATES["end"])
        markets = [("bitbank", "BTC/JPY"), ("bybit", "BTC/USDT"), ("bybit", "BTC/USDT:USDT")]
        seen = {self.info["dataset_id"]}
        for venue, symbol in markets:
            source = {}
            for i in range(2):
                key = f"2025010{3+i}"
                t = first+i*DAY
                if venue == "bitbank":
                    trades = [dict(transaction_id=100*i+9*j, executed_at=t//1000, side=side,
                                   amount="0.5", price="100") for j,side in enumerate(("buy","sell"))]
                    source[f"https://public.bitbank.cc/btc_jpy/transactions/{key}"] = json.dumps(
                        dict(success=1, data=dict(transactions=trades))).encode()
                elif ":" in symbol:
                    url = f"https://public.bybit.com/trading/BTCUSDT/BTCUSDT2025-01-0{3+i}.csv.gz"
                    source[url] = gzip.compress(("timestamp,symbol,side,size,price,trdMatchID\n"
                        f"{t//1000000}.000003,BTCUSDT,Buy,0.5,100,z-{i}\n"
                        f"{t//1000000}.000003,BTCUSDT,Sell,0.5,100,a-{i}\n").encode())
                else:
                    url = f"https://public.bybit.com/spot/BTCUSDT/BTCUSDT_2025-01-0{3+i}.csv.gz"
                    source[url] = gzip.compress(("id,timestamp,price,volume,side\n"
                        f"1,{t//1000},100,0.5,buy\n2,{t//1000},100,0.5,sell\n").encode())
            args = dict(DATES, exchange=venue, symbol=symbol)
            with patch("rbot.ai.venues.urlopen", side_effect=lambda url,timeout: io.BytesIO(source[url])) as request:
                info = sync(**args)
                self.assertEqual(info["verified_days"], 2, info)
                self.assertEqual(sync(**args)["dataset_id"], info["dataset_id"])
                self.assertEqual(request.call_count, 2)
            self.assertFalse(info["id_continuity_checked"])
            self.assertNotIn(info["dataset_id"], seen)
            seen.add(info["dataset_id"])
            query = dict(**args, dataset_id=info["dataset_id"])
            with self.assertRaisesRegex(ValueError,"STALE_DATASET"):
                get_ohlc(**dict(args,dataset_id=self.info["dataset_id"]),interval_us=1)
            start = first+DAY-1
            w = dict(**query,from_us=start,to_us=stop-1)
            a = get_ticks(**w,limit=1)
            b = get_ticks(**w,after_id=a["next_after_id"])
            self.assertEqual(b["items"][0]["side"],"Sell")
            ctx = get_trade_context(**query,trade_id=a["next_after_id"],before=1,after=1)
            self.assertEqual(ctx["selected_index"],1)
            self.assertEqual(ctx["items"][0]["trade_id"],info["days"][0]["last_id"])
            if ":" in symbol:
                self.assertEqual(a["items"][0]["timestamp_us"],first+DAY+3)
            elif venue == "bybit":
                self.assertEqual(a["next_after_id"],"20250104:1")
            plan = dict(**query,strategy="spot_breakout_v1", split="2025-01-04",
                        lookback=2,hold_hours=2,hours_utc=[0],min_buy_pct=30,
                        capital="1000",quantity="1",fee_bps=2,slippage_bps=1,
                        min_trades=1,max_drawdown_pct=20)
            result = evaluate_strategy_plan(plan)
            if ":" in symbol:
                self.assertIn("UNSUPPORTED_SPOT_MARKET",result["errors"])
            else:
                self.assertIn("run_id",result)
                self.assertEqual(list_runs()["items"][0]["exchange"], venue)

    def test_markets(self):
        for venue, symbol in [("binance","BTC/USDT"),("bitbank","BTC/JPY"),("bybit","BTC/USDT")]:
            self.assertIsNone(list_markets(venue,symbol=symbol)["items"][0]["coverage"])
        def supported(category, symbol):
            return list_markets("bybit", category, symbol)["items"][0]["capabilities"]["archive"]["supported"]
        self.assertFalse(supported("spot","BTC/USDT"))
        self.assertTrue(supported("swap","BTC/USDT:USDT"))

    def test_capabilities(self):
        import socket
        from unittest import mock
        from rbot import Runner
        from rbot.ai import capabilities
        from rbot.ai.capabilities import INTERNAL, get_capabilities
        with mock.patch.object(socket, "socket", side_effect=AssertionError("network")):
            overview = get_capabilities()
            pages = {topic: get_capabilities(topic) for topic in overview["topics"]}
        self.assertEqual((overview["rbot_version"], overview["end_day_included"]), (rbot.__version__, True))
        self.assertLess(len(json.dumps(overview)), 6000)
        for version, linked in (("9.0.0a1", True), ("9.0.0b1", False), ("9.0.0", False)):
            with mock.patch.object(rbot, "__version__", version):
                setup = get_capabilities()["python_setup"]
            self.assertIn("--with rbot==" + version, setup)
            self.assertEqual("expanded_assets/v" + version in setup, linked)
        rows = {row["name"]: row for row in overview["features"]}
        self.assertEqual({row["name"] for row in overview["features"] if not row["available"]},
                         {"run_builtin_strategy"})
        # A new way to run a strategy must be added to the features, or to INTERNAL.
        methods = {name for name in dir(Runner) if not name.startswith("_") and callable(getattr(Runner, name))}
        listed = {row["entry"].split(".")[-1] for row in rows.values() if row["entry"].startswith("rbot.Runner.")}
        self.assertEqual(methods-INTERNAL, listed)
        for name in listed:
            self.assertTrue(getattr(Runner, name).__doc__, name)
        self.assertIn("back_test_multi", Runner.__doc__)
        for topic in ("single_market_backtest", "multi_market_backtest"):
            body = pages[topic]
            self.assertLess(len(json.dumps(body)), 12000)
            self.assertIn("agent", body["signature"])
            self.assertIn("on_tick", body["reference"])
            self.assertIn("Not reproduced", body["reference"])
            self.assertIn("after fees", body["reference"])
            self.assertIn("list_runs", body["results"])
            compile(body["example"], topic, "exec")
            self.assertNotIn(os.path.expanduser("~"), json.dumps(body))
        self.assertIn("suggested_commands", " ".join(pages["prepare_data"]["steps"]))
        with self.assertRaisesRegex(ValueError, "UNKNOWN_TOPIC"):
            get_capabilities("x")
        with mock.patch.dict(os.environ, RBOT_AI_EVALUATE="1"):
            self.assertTrue(all(row["available"] for row in get_capabilities()["features"]))

        class OldRunner:
            back_test, dry_run, real_run = Runner.back_test, Runner.dry_run, Runner.real_run
            start_proxy = Runner.start_proxy

        with mock.patch.object(capabilities, "Runner", OldRunner):
            row = next(r for r in get_capabilities()["features"] if r["name"] == "multi_market_backtest")
            self.assertFalse(row["available"])
            self.assertIn("RUNNER_METHOD_MISSING", row["reason"])
            self.assertIn("upgrade", row["enable"])
            body = get_capabilities("multi_market_backtest")
            self.assertEqual((body["feature"], body["example"]), (row, None))

    def test_examples(self):
        from rbot.ai.capabilities import EXAMPLES, get_capabilities
        first, _ = interval(DATES["start"], DATES["end"])
        for venue in ("bitbank", "binance"):
            folder, name = archive("BTC/JPY", venue)
            folder.mkdir(parents=True)
            for day in range(2):
                # Every 30 s. Bitbank is 0.5% higher during minutes 30-34 of every hour.
                rows = range(2880)
                prices = [15_000_000.*(1.005 if venue == "bitbank" and i//2 % 60 in range(30, 35) else 1)
                          + i//4 % 7*10 for i in rows]
                path = folder / f"{name}-2025010{3+day}.parquet"
                pq.write_table(pa.table(dict(timestamp=[first+day*DAY+i*30_000000 for i in rows],
                                             order_side=["Buy", "Buy", "Sell", "Sell"]*720, price=prices,
                                             size=[0.006]*2880, id=[str(day*2880+i) for i in rows])), path)
                if venue == "binance":
                    path.with_suffix(".parquet.binance-spot-v2.sha256").write_text(
                        hashlib.sha256(path.read_bytes()).hexdigest())
        from decimal import Decimal
        from types import SimpleNamespace
        from rbot.ai.example_multi import SIZE, SpreadAgent
        # The example must reverse its position, not only close it.
        sent = []
        book = {name: SimpleNamespace(price_age_sec=0, market_order=lambda side, size, name=name:
                                      sent.append((name, side, size))) for name in ("bitbank", "binance")}
        agent = SpreadAgent()
        for name, price in (("binance", 100.), ("bitbank", 101.), ("bitbank", 99.)):
            agent.on_tick(book, name, "Buy", price, 1.)
        self.assertEqual(sent, [("bitbank", "Sell", SIZE), ("binance", "Buy", SIZE),
                                ("bitbank", "Buy", 2*SIZE), ("binance", "Sell", 2*SIZE)])
        self.assertIsInstance(SIZE, Decimal)
        self.assertEqual(set(EXAMPLES), {"single_market_backtest", "multi_market_backtest"})
        for topic in EXAMPLES:
            with self.subTest(topic=topic):
                # Run the text an AI receives, as a script of its own.
                path = os.path.join(self.tmp.name, topic + ".py")
                with open(path, "w", encoding="utf-8") as file:
                    file.write(get_capabilities(topic)["example"])
                # One day only: each call of session.ohlcv takes milliseconds, more on CI.
                done = subprocess.run([sys.executable, "-I", path, DATES["start"], DATES["start"]], timeout=120,
                                      capture_output=True, text=True,
                                      env=dict(os.environ, RBOT_DB_ROOT=self.tmp.name))
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertGreater(int(done.stdout.split("fills")[1]), 0, done.stdout)

    def test_mcp_config(self):
        import shlex
        from unittest import mock
        from rbot.ai import setup
        with tempfile.TemporaryDirectory() as tmp:
            # Windows only finds launchers that have an executable extension.
            name = "rbot-ai.exe" if sys.platform == "win32" else "rbot-ai"
            script = os.path.join(os.path.realpath(tmp), "my venv", name)
            os.makedirs(os.path.dirname(script))
            with open(script, "w") as f:
                f.write("#!/bin/sh\n")
            os.chmod(script, 0o755)
            for root in ("", os.path.join(tmp, "data")):
                with mock.patch.object(sys, "argv", [script]), \
                     mock.patch.dict(os.environ, {"RBOT_DB_ROOT": root}):
                    env = {"RBOT_DB_ROOT": root} if root else {}
                    flags = ["--env", "RBOT_DB_ROOT=" + root] if root else []
                    entry = json.loads(setup.render("claude-desktop"))["mcpServers"]["rbot"]
                    self.assertEqual(entry, dict(command=script, args=["serve"], **({"env": env} if env else {})))
                    if sys.platform != "win32":
                        self.assertEqual(shlex.split(setup.render("claude-code")),
                                         ["claude", "mcp", "add", "--scope", "user", "rbot", *flags, "--", script, "serve"])
                        self.assertEqual(shlex.split(setup.render("codex")),
                                         ["codex", "mcp", "add", "rbot", *flags, "--", script, "serve"])
                    if sys.version_info >= (3, 11):
                        import tomllib
                        parsed = tomllib.loads(setup.render("chatgpt"))["mcp_servers"]["rbot"]
                        self.assertEqual(parsed, entry)
        cmd = [sys.executable, "-m", "rbot.ai", "mcp_config"]
        text = subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL)
        self.assertEqual(text.count("\n# ") + text.startswith("# "), len(setup.CLIENTS))
        self.assertNotEqual(subprocess.run(cmd + ["unknown"], capture_output=True).returncode, 0)

    def test_stdio(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client
        cmd = [sys.executable, "-I", "-m", "rbot.ai"]
        query = dict(exchange="bitbank",symbol="BTC/JPY")
        cli = json.loads(subprocess.check_output(cmd+["list_markets",json.dumps(query)]))
        async def check(enabled):
            params = StdioServerParameters(command=cmd[0],args=cmd[1:]+["serve"],
                                          env={"RBOT_DB_ROOT": self.tmp.name, "RBOT_AI_EVALUATE": str(int(enabled))})
            async with stdio_client(params) as streams, ClientSession(*streams) as client:
                server = await client.initialize()
                self.assertEqual(server.serverInfo.version, rbot.__version__)
                intro = server.instructions.split("\n\n")[0]
                self.assertLessEqual(len(intro), 512)
                self.assertLess(len(server.instructions), 2048)
                for text in ("get_capabilities", "back test", "tell the user why", "suggested_commands"):
                    self.assertIn(text, intro)
                tools = (await client.list_tools()).tools
                self.assertEqual(tools[0].name, "get_capabilities")
                names = {tool.name for tool in tools}
                for args in ({}, {"topic": "multi_market_backtest"}):
                    result = await client.call_tool("get_capabilities", args)
                    self.assertFalse(result.isError, result.content)
                    body = result.structuredContent
                    body = body.get("result", body)
                    self.assertEqual(body["rbot_version"], rbot.__version__)
                self.assertIn("back_test_multi(", body["signature"])
                self.assertNotIn("sync",names)
                self.assertNotIn("index_history",names)
                self.assertTrue({"get_ticks","get_tick_bars","analyze_tick_flow","analyze_spread"} <= names)
                first,_ = interval(DATES["start"],DATES["end"])
                for name, args in [
                    ("get_ohlc", dict(interval_us=90_000000)),
                    ("get_volume_bars", dict(from_us=first, to_us=first+2, volume="2")),
                    ("get_trade_context", dict(trade_id="48")),
                ]:
                    result = await client.call_tool(name, dict(**self.query, **args))
                    self.assertFalse(result.isError, result.content)
                    body = result.structuredContent
                    self.assertTrue(body.get("result", body)["items"])
                tape = await client.call_tool("get_ticks",dict(**self.query,from_us=first,to_us=first+2))
                body = tape.structuredContent
                self.assertEqual([t["trade_id"] for t in body.get("result",body)["items"]],["0","1"])
                self.assertEqual("evaluate_strategy_plan" in names, enabled)
                storage = await client.call_tool("get_storage_info", {})
                body = storage.structuredContent
                self.assertEqual(body.get("result",body)["data_root"], rbot.get_data_root())
                if enabled:
                    plan = dict(**self.query, strategy="spot_breakout_v1", split="2025-01-04",
                                lookback=2, hold_hours=2, hours_utc=[3,4,5], min_buy_pct=10,
                                capital="1000", quantity="1", fee_bps=2, slippage_bps=1,
                                min_trades=100, max_drawdown_pct=20)
                    response = await client.call_tool("evaluate_strategy_plan",{"plan":plan})
                    body = response.structuredContent
                    self.assertEqual(body.get("result",body)["status"],"inconclusive")
                    self.assertIn("run_id",body.get("result",body))
                    return
                result = await client.call_tool("list_markets",query)
                self.assertEqual(result.structuredContent.get("result",result.structuredContent),cli)
                data = await client.call_tool("get_ohlcv", self.query)
                self.assertEqual(data.structuredContent.get("result",data.structuredContent),get_ohlcv(**self.query))
        # A server that stops answering must fail the test instead of blocking it.
        for enabled in (False, True):
            asyncio.run(asyncio.wait_for(check(enabled), 180))


if __name__ == "__main__":
    unittest.main()
