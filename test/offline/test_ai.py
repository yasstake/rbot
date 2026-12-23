"""Installed wheel integration with the real Rust archive verifier and MCP stdio."""
import asyncio
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest


import pyarrow as pa
import pyarrow.parquet as pq
import rbot
os.environ["RBOT_PUBLIC_ONLY"] = "1"
from rbot.ai import list_markets
from rbot.ai.history import (archive, interval, index_history, sync, analyze_market, get_ohlcv,
                             get_data_coverage, DAY)

DATES = dict(symbol="BTC/USDT", start="2025-01-03", end="2025-01-05")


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
        query = dict(symbol="BTC/USDT", start="2025-01-01", end="2025-01-06")
        info = get_data_coverage(**query)
        self.assertEqual(info["needs_review"], [])
        self.assertEqual([(c["action"], c["start"], c["end"]) for c in info["suggested_commands"]],
                         [("sync", "2025-01-01", "2025-01-03"), ("sync", "2025-01-05", "2025-01-06")])
        self.assertEqual(info["suggested_commands"][0]["command"],
                         "rbot-ai sync '" + json.dumps(dict(exchange="binance", symbol="BTC/USDT",
                                                            start="2025-01-01", end="2025-01-03")) + "'")
        before = info["dataset_id"]
        self.path.touch()
        os.utime(self.path, ns=(self.path.stat().st_mtime_ns + 10**9,)*2)
        info = get_data_coverage(**query)
        self.assertEqual(info["suggested_commands"][1],
                         dict(action="index_history", start="2025-01-04", end="2025-01-05",
                              command=info["suggested_commands"][1]["command"]))
        self.assertNotEqual(info["dataset_id"], before)
        index = self.path.with_suffix(".index.json")
        index.write_text(json.dumps(dict(status="unverified")))
        os.utime(index, ns=(self.path.stat().st_mtime_ns + 10**9,)*2)
        info = get_data_coverage(**query)
        self.assertEqual(info["needs_review"], ["20250104"])
        self.assertEqual(len(info["suggested_commands"]), 2)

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
                await client.initialize()
                names = {tool.name for tool in (await client.list_tools()).tools}
                self.assertNotIn("sync",names)
                self.assertNotIn("index_history",names)
                self.assertTrue({"get_ticks","get_tick_bars","analyze_tick_flow"} <= names)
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
