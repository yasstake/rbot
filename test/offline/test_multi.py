"""Back test one agent on several markets with synthetic archives. No network access."""

import json
import os
import shutil
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from rbot import Bitbank, Hyperliquid, OrderSide, OrderStatus, Runner, set_data_root

SEC = 1_000_000
DAY = 86400 * SEC
START = (int(datetime.now(timezone.utc).timestamp() * 1e6) // DAY - 4) * DAY
END = START + 2 * DAY


def temporary_directory():
    # Markets keep their DB open, and Windows cannot delete open files.
    if os.name == "nt" and sys.version_info >= (3, 10):
        return tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
    return tempfile.TemporaryDirectory()


class Recorder:
    """Records every callback, and trades on a fixed schedule."""

    def __init__(self, trade=None):
        self.calls = []
        self.events = []
        self.tape = []
        self.trade = trade

    def on_backtest_trade(self, name, trade):
        self.tape.append((name, trade.id))

    def on_init(self, sessions):
        for session in sessions.values():
            session.clock_interval_sec = 3600

    def on_clock(self, sessions, clock):
        self.calls.append(("clock", None, clock))

    def on_tick(self, sessions, name, side, price, size):
        session = sessions[name]
        self.calls.append(("tick", name, session.timestamp, side, price, size))
        if self.trade:
            self.trade(self, sessions, name)

    def on_update(self, sessions, name, order):
        self.events.append((name, order.status, order.order_side, order.execute_price,
                            order.execute_size, order.update_time))


class MultiMarketTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = temporary_directory()
        cls.addClassCleanup(directory.cleanup)
        cls.root = directory.name
        set_data_root(cls.root)
        fills = Path(directory.name) / "node_fills_by_block"
        for day in range(2):
            folder = fills / str(day)
            folder.mkdir(parents=True)
            lines = []
            for i in range(1440):
                base = (START + day * DAY) // 1000 + i * 60_000
                events = []
                # SOL twice a minute. ETH every third minute, sometimes at the same time.
                for coin, every, shift, price in (("SOL", 1, 0, 100), ("ETH", 3, i % 2 * 500, 2000)):
                    if i % every == 0:
                        tid = day * 10_000 + i + (1_000_000 if coin == "ETH" else 0)
                        fill = dict(coin=coin, px=str(price + (i // every) % 7), sz="1.5",
                                    side="B" if (i // every) % 2 else "A", time=base + shift,
                                    tid=tid, crossed=True, oid=tid)
                        events += [["0xt", fill], ["0xm", dict(fill, crossed=False)]]
                fill = dict(coin="SOL", px=str(103 + i % 3), sz="1.5", side="A" if i % 2 else "B",
                            time=base + 30_000, tid=2_000_000 + day * 10_000 + i, crossed=True, oid=1)
                events += [["0xt", fill], ["0xm", dict(fill, crossed=False)]]
                # BTC is only ever bought, DOGE only ever sold.
                for coin, px, sz, side, tid in (("BTC", "100000", "0.01", "B", 3_000_000),
                                                ("DOGE", "0.1", "200", "A", 4_000_000)):
                    fill = dict(coin=coin, px=px, sz=sz, side=side, time=base,
                                tid=tid + day * 10_000 + i, crossed=True, oid=2)
                    events += [["0xt", fill], ["0xm", dict(fill, crossed=False)]]
                lines.append(json.dumps(dict(local_time="", block_time="", block_number=i, events=events)))
                if (i + 1) % 60 == 0:
                    (folder / str(i // 60)).write_text("\n".join(lines))
                    lines = []
        cls.hyper = Hyperliquid()
        cls.sol = cls.hyper.open_market("SOL/USDC:USDC")
        cls.eth = cls.hyper.open_market("ETH/USDC:USDC")
        cls.btc = cls.hyper.open_market("BTC/USDC:USDC")
        cls.doge = cls.hyper.open_market("DOGE/USDC:USDC")
        for market in (cls.sol, cls.eth, cls.btc, cls.doge):
            reports = market.import_node_fills(str(fills))
            assert [r["status"] for r in reports] == ["archived"] * 2, reports
        # The same ETH trades, stored as another exchange.
        cls.bitbank = Bitbank()
        cls.xrp = cls.bitbank.open_market("XRP/JPY")
        archives = {p.parent.parent.name: p for p in Path(directory.name).rglob("ARCHIVE")}
        for path in archives["ETH"].glob("*.parquet"):
            shutil.copy(path, archives["xrp_jpy"] / path.name.replace("ETH", "xrp_jpy"))
        cls.xrp = cls.bitbank.open_market("XRP/JPY")

    def run_multi(self, agent, markets=None, **kwargs):
        if markets is None:
            markets = {"sol": (self.hyper, self.sol), "eth": (self.hyper, self.eth)}
        args = dict(start_time=START, end_time=END)
        args.update(kwargs)
        return Runner().back_test_multi(markets=markets, agent=agent, **args)

    def test_trades_are_merged_in_time_order(self):
        agent = Recorder()
        sessions = self.run_multi(agent)
        self.assertEqual(list(sessions), ["sol", "eth"])
        ticks = [c for c in agent.calls if c[0] == "tick"]
        keys = [(c[2], ("sol", "eth").index(c[1])) for c in ticks]
        self.assertEqual(keys, sorted(keys))
        self.assertGreater(len({t for t, i in keys if i == 0} & {t for t, i in keys if i == 1}), 100)
        # The first trade of each market is used to warm up.
        self.assertEqual(sum(c[1] == "sol" for c in ticks), 5760 - 1)
        self.assertEqual(sum(c[1] == "eth" for c in ticks), 960 - 1)
        # The tape has every trade, including the warm-up, with its original ID.
        self.assertEqual(len(set(agent.tape)), 5760 + 960)
        self.assertEqual(agent.tape[:3], [("sol", "0"), ("eth", "1000000"), ("sol", "2000000")])
        clocks = [c[2] for c in agent.calls if c[0] == "clock"]
        self.assertEqual(clocks, [START + h * 3600 * SEC for h in range(1, 48)])
        # Every trade before the clock has been delivered, and none after it.
        for before, call, after in zip(agent.calls, agent.calls[1:], agent.calls[2:]):
            if call[0] == "clock":
                self.assertLess(before[2], call[2])
                self.assertGreaterEqual(after[2], call[2])

    def test_no_market_sees_the_future(self):
        checked = []

        def look(agent, sessions, name):
            now = sessions[name].timestamp
            for key, session in sessions.items():
                self.assertEqual(session.timestamp, now)
                self.assertLessEqual(session.last_trade_time, now)
                self.assertEqual(session.price_age_sec, (now - session.last_trade_time) / SEC)
                self.assertLess(session.price_age_sec, 60 if key == "sol" else 181)
            if len(agent.calls) % 499 == 0:
                for key, session in sessions.items():
                    for width in (50, 60, 600):
                        bar = session.ohlcv(width, 30).rows(named=True)[-1]
                        begin = round(bar["timestamp"].replace(tzinfo=timezone.utc).timestamp()) * SEC
                        past = [c for c in agent.calls if c[1] == key and begin <= c[2] < now]
                        self.assertEqual(bar["count"], len(past), (key, width, now))
                        self.assertEqual(bar["close"], past[-1][4])
                        both = session.ohlcvv(width, 30).rows(named=True)
                        self.assertEqual(sum(b["count"] for b in both if b["timestamp"] == bar["timestamp"]),
                                         len(past))
                        checked.append(now % (60 * SEC) != 0)
        self.run_multi(Recorder(look))
        self.assertIn(True, checked)  # some checks fell inside a minute
        self.assertGreater(len(checked), 50)

    def test_two_exchanges_trade_separately(self):
        sent = {}

        def trade(agent, sessions, name):
            ticks = len(agent.calls)
            if ticks == 100:
                sent["sol"], = sessions["sol"].market_order("Buy", Decimal(2))
                sent["xrp"], = sessions["xrp"].market_order("Sell", Decimal(1))
            for order in sent.values():
                self.assertEqual(order.status, OrderStatus.New)
        agent = Recorder(trade)
        sessions = self.run_multi(agent, {"sol": (self.hyper, self.sol), "xrp": (self.bitbank, self.xrp)})
        self.assertEqual((sessions["sol"].position, sessions["xrp"].position), (2, -1))
        self.assertNotEqual(sent["sol"].order_id, sent["xrp"].order_id)
        # 2 SOL need two prints of 1.5. 1 XRP needs one.
        self.assertEqual([(n, str(s), size) for n, s, _, _, size, _ in agent.events if n == "sol"],
                         [("sol", "PartiallyFilled", 1.5), ("sol", "Filled", 0.5)])
        self.assertEqual([e[4] for e in agent.events if e[0] == "xrp"], [1])
        self.assertTrue(all(e[5] > sent["sol"].create_time for e in agent.events))

    def test_one_market_matches_back_test(self):
        def orders(session, count):
            if count % 97 == 5:
                session.market_order("Buy" if count % 2 else "Sell", Decimal(2))
            if count % 31 == 7:
                session.limit_order("Buy", Decimal(102), Decimal(2))
            if count % 41 == 9:
                session.limit_order("Sell", Decimal(104), Decimal(2))
            if count % 53 == 0 and session.buy_orders:
                session.cancel_order(session.buy_orders[0].order_id)

        class Single:
            def __init__(self):
                self.calls, self.events, self.bars = [], [], []

            def on_init(self, session):
                session.clock_interval_sec = 3600

            def on_clock(self, session, clock):
                self.calls.append(("clock", None, clock))
                self.bars.append(session.ohlcv(600, 5).rows())

            def on_tick(self, session, side, price, size):
                self.calls.append(("tick", "sol", session.timestamp, side, price, size))
                orders(session, len(self.calls))

            def on_update(self, session, order):
                self.events.append(("sol", order.status, order.order_side, order.execute_price,
                                    order.execute_size, order.update_time))

        class Multi(Recorder):
            bars = None

            def on_clock(self, sessions, clock):
                super().on_clock(sessions, clock)
                self.bars = (self.bars or []) + [sessions["sol"].ohlcv(600, 5).rows()]

        single = Single()
        expected = Runner().back_test(exchange=self.hyper, market=self.sol, agent=single,
                                      start_time=START, end_time=END - 1)
        multi = Multi(lambda agent, sessions, name: orders(sessions[name], len(agent.calls)))
        actual = self.run_multi(multi, {"sol": (self.hyper, self.sol)},
                                order_latency_ms=0, cap_to_trade_volume=False)["sol"]
        self.assertGreater(len(single.events), 100)
        self.assertEqual(multi.calls, single.calls)
        self.assertEqual(multi.events, single.events)
        self.assertEqual(multi.bars, single.bars)
        self.assertTrue(all(len(bars) == 5 for bars in multi.bars[1:]))
        for key in ("position", "profit", "total_profit", "home_change", "foreign_change"):
            self.assertEqual(getattr(actual, key), getattr(expected, key), key)

    def test_orders_without_latency_settle_in_every_market(self):
        """An order for the other market must not wait for a trade of that market."""
        seen = []

        def trade(agent, sessions, name):
            if len(agent.calls) == 100:
                for session in sessions.values():
                    session.market_order("Buy", Decimal(1))
                    session.market_order("Buy", Decimal(1))
            elif len(agent.calls) == 101:
                seen.extend(session.position for session in sessions.values())
        agent = Recorder(trade)
        self.run_multi(agent, order_latency_ms=0, cap_to_trade_volume=False)
        self.assertEqual(seen, [2, 2])
        self.assertEqual([e[0] for e in agent.events], ["sol", "sol", "eth", "eth"])
        self.assertEqual(len({e[5] for e in agent.events}), 1)

    def test_the_order_of_markets_does_not_decide_when_orders_settle(self):
        """The last on_tick orders in sol, its fill orders in eth, and that fill orders in sol."""
        venues = {"sol": (self.hyper, self.sol), "eth": (self.hyper, self.eth)}

        class Chain(Recorder):
            last = None

            def on_tick(self, sessions, name, *args):
                super().on_tick(sessions, name, *args)
                if len(self.calls) == self.last:
                    sessions["sol"].market_order("Buy", Decimal(1))

            def on_update(self, sessions, name, order):
                super().on_update(sessions, name, order)
                if len(self.events) < 3:
                    sessions["eth" if name == "sol" else "sol"].market_order("Buy", Decimal(1))

        results = []
        args = dict(order_latency_ms=0, cap_to_trade_volume=False)
        probe = Recorder()
        self.run_multi(probe, venues, **args)
        for names in (["sol", "eth"], ["eth", "sol"]):
            agent = Chain()
            agent.last = len(probe.calls)
            sessions = self.run_multi(agent, {name: venues[name] for name in names}, **args)
            results.append((sessions["sol"].position, sessions["eth"].position, [e[0] for e in agent.events]))
        self.assertEqual(results[0], results[1])
        self.assertEqual(results[0], (1, 1, ["sol"]))  # the answer to the last fill counts, without on_update

    def test_on_update_sees_every_order_of_the_callback_before_it(self):
        """Position and account of all markets, or an agent would send an order again."""
        seen = []
        coin = {"sol": self.sol, "eth": self.eth}

        def held(name, session):
            return session.position, session.psudo_account.extract_pair(coin[name].config).foreign

        class Pair(Recorder):
            def on_update(self, sessions, name, order):
                super().on_update(sessions, name, order)
                seen.append([held(name, session) for name, session in sessions.items()])

        def both(agent, sessions, name):
            if len(agent.calls) == 100:
                for session in sessions.values():
                    session.market_order("Buy", Decimal(1))
        self.run_multi(Pair(both), order_latency_ms=0, cap_to_trade_volume=False)
        self.assertEqual(seen, [[(1, 1), (1, 1)]] * 2)

        class Twice:
            count, seen = 0, []

            def on_tick(self, session, side, price, size):
                self.count += 1
                if self.count == 10:
                    session.market_order("Buy", Decimal(1))
                    session.market_order("Buy", Decimal(1))

            def on_update(self, session, order):
                self.seen.append(held("sol", session))
        agent = Twice()
        Runner().back_test(exchange=self.hyper, market=self.sol, agent=agent, start_time=START, end_time=END - 1)
        self.assertEqual(agent.seen, [(2, 2), (2, 2)])

    def test_an_error_in_a_callback_keeps_position_and_account_together(self):
        class Fails:
            session, count = None, 0

            def __init__(self, where):
                self.where = where

            def on_tick(self, session, side, price, size):
                self.count += 1
                self.session = session
                if self.count == 10:
                    if self.where == "on_tick":
                        session.limit_order("Buy", Decimal(200), Decimal(1))  # the next sale fills it
                    else:
                        session.market_order("Buy", Decimal(1))
                        session.market_order("Buy", Decimal(1))
                if self.where == "on_tick" and self.count > 10 and session.position:
                    raise KeyError("agent")

            def on_update(self, session, order):
                if self.where == "on_update":
                    raise KeyError("agent")

            def on_account_update(self, session, account):
                pass

        for where, position in (("on_update", 2), ("on_tick", 1)):
            agent = Fails(where)
            with self.assertRaises(KeyError):
                Runner().back_test(exchange=self.hyper, market=self.sol, agent=agent, start_time=START, end_time=END - 1)
            session = agent.session
            self.assertEqual(session.position, position, where)
            self.assertEqual(session.psudo_account.extract_pair(self.sol.config).foreign, position, where)

    def test_back_test_bars_have_no_future_trades(self):
        test = self
        checked = []

        class Agent:
            past, last = [], None

            def on_init(self, session):
                session.clock_interval_sec = 60

            def on_backtest_trade(self, trade):
                if self.last is not None:
                    self.past.append(self.last)
                self.last = trade.time

            def check(self, session, now, past):
                for width in (50, 60, 600):
                    bar = session.ohlcv(width, 5).rows(named=True)[-1]
                    begin = round(bar["timestamp"].replace(tzinfo=timezone.utc).timestamp()) * SEC
                    count = sum(begin <= t < now for t in past)
                    test.assertEqual(bar["count"], count, (width, now))
                    rows = session.ohlcvv(width, 5).rows(named=True)
                    test.assertEqual(sum(b["count"] for b in rows if b["timestamp"] == bar["timestamp"]), count)
                    checked.append(now % (60 * SEC) != 0)
                expected = sum(1.5 for t in past if now - 600 * SEC <= t < now)
                for end in (0, END, now):
                    vap = session.vap(now - 600 * SEC, end, 1)
                    test.assertAlmostEqual(vap["volume"].sum(), expected)

            def on_clock(self, session, clock):
                if len(self.past) % 98 == 0:
                    self.check(session, clock, self.past)  # includes the last trade

            def on_tick(self, session, side, price, size):
                if len(self.past) % 97 == 50:
                    self.check(session, self.last, self.past)
        Runner().back_test(exchange=self.hyper, market=self.sol, agent=Agent(),
                           start_time=START, end_time=END - 1)
        self.assertEqual({True, False}, set(checked))
        self.assertGreater(len(checked), 100)
        # An explicit end inside a minute is respected too, and 0 still means everything.
        self.assertEqual(self.sol.ohlcv(START, START + 90 * SEC, 60)["count"].to_list(), [2, 1])
        for _ in range(3):  # reading again must not count the last trade twice
            self.assertEqual(self.sol.ohlcv(START, 0, 60)["count"].sum(), 5760)
            self.assertEqual(self.sol.ohlcvv(START, 0, 60)["count"].sum(), 5760)

    def test_runs_are_repeatable(self):
        def trade(agent, sessions, name):
            if len(agent.calls) % 50 == 0:
                sessions["sol"].market_order("Buy", Decimal(2))
                sessions["eth"].market_order("Sell", Decimal(2))
        first, second = Recorder(trade), Recorder(trade)
        self.run_multi(first)
        self.run_multi(second)
        self.assertGreater(len(first.events), 100)
        self.assertEqual((first.calls, first.events), (second.calls, second.events))

    def test_fills_before_the_first_tick_are_reported(self):
        # From 30 s on only SOL trades. ETH follows at 180.5 s, which ends the warm-up.
        class Agent(Recorder):
            accounts = []

            def on_init(self, sessions):
                sessions["sol"].limit_order("Sell", Decimal(100), Decimal("1.5"))

            def on_update(self, sessions, name, order):
                super().on_update(sessions, name, order)
                self.calls.append(("update", name, order.update_time))

            def on_account_update(self, sessions, name, account):
                self.accounts.append((name, sessions["sol"].position, account["SOL"].volume))
        agent = Agent()
        sessions = self.run_multi(agent, start_time=START + SEC, end_time=START + 600 * SEC)
        self.assertEqual(sessions["sol"].position, -1.5)
        self.assertEqual(agent.events, [
            ("sol", OrderStatus.New, OrderSide.Sell, 0, 0, START + 30 * SEC),
            ("sol", OrderStatus.Filled, OrderSide.Sell, 100, 1.5, START + 60 * SEC)])
        self.assertEqual([c[0] for c in agent.calls[:3]], ["update", "update", "tick"])
        self.assertEqual([(name, float(size)) for name, _, size in agent.accounts], [("sol", -1.5)])

    def test_one_sell_sets_both_edges(self):
        # As in back_test, where the ask is one price step above the first Sell.
        ticks = []

        class Single:
            def on_tick(self, session, side, price, size):
                ticks.append((session.timestamp, session.last_price))
        Runner().back_test(exchange=self.hyper, market=self.doge, agent=Single(),
                           start_time=START, end_time=END - 1)

        class Multi:
            seen = []

            def on_tick(self, sessions, name, side, price, size):
                session = sessions[name]
                self.seen.append((session.timestamp, session.last_price))
        self.run_multi(Multi(), {"doge": (self.hyper, self.doge)})
        self.assertEqual(len(ticks), 2880 - 1)
        self.assertEqual(Multi.seen, ticks)
        self.assertTrue(all(0 < bid < ask for _, (bid, ask) in ticks))

    def test_a_market_with_only_buys_is_an_error(self):
        class Agent:
            def on_tick(agent, sessions, name, side, price, size):
                self.fail("the agent must not be called")
        with self.assertRaisesRegex(RuntimeError, "'btc' has no Sell trade"):
            self.run_multi(Agent(), {"sol": (self.hyper, self.sol), "btc": (self.hyper, self.btc)})

    def test_period_and_price_age(self):
        agent = Recorder()
        self.run_multi(agent, start_time=START + 3600 * SEC, end_time=START + 7200 * SEC)
        times = [c[2] for c in agent.calls]
        self.assertGreaterEqual(min(times), START + 3600 * SEC)
        self.assertLess(max(times), START + 7200 * SEC)

        refused = []

        def trade(agent, sessions, name):
            if name == "sol" and sessions["eth"].price_age_sec > 90:
                with self.assertRaisesRegex(ValueError, "stale price"):
                    sessions["eth"].market_order("Buy", Decimal(1))
                refused.append(1)
        self.run_multi(Recorder(trade), max_price_age_sec=90)
        self.assertTrue(refused)

    def test_bad_requests_fail_before_replay(self):
        def never(*args):
            self.fail("the agent must not be called")

        class Old:
            on_init = lambda self, session: never()
            on_clock = lambda self, session, clock: never()

        class OldTick:
            on_tick = lambda self, session, side, price, size: never()

        class New:
            on_tick = lambda self, sessions, name, side, price, size: never()

        for agent, reason in [(Old(), "rename 'session'"), (OldTick(), "must be ported")]:
            with self.assertRaisesRegex(RuntimeError, reason):
                self.run_multi(agent)
        for kwargs, reason in [
            (dict(start_time=START - DAY), "'sol' lacks 1 day.*'eth' lacks 1 day"),
            (dict(end_time=END + 1), "lacks 1 day"),
            (dict(start_time=END, end_time=START), "earlier"),
            (dict(markets={}), "empty"),
            (dict(markets={"sol": self.sol}), "tuple"),
            (dict(order_latency_ms=-1), "order_latency_ms"),
            (dict(max_price_age_sec=float("nan")), "max_price_age_sec"),
            (dict(catalog_version="other"), "catalog version mismatch"),
        ]:
            with self.subTest(reason=reason), self.assertRaisesRegex(RuntimeError, reason):
                self.run_multi(New(), **kwargs)

    def test_dry_run_multi_checks_before_connecting(self):
        class Single:
            def on_tick(self, session, side, price, size):
                raise AssertionError
        markets = {"sol": (self.hyper, self.sol), "eth": (self.hyper, self.eth)}
        for error, args in (
                ("dry_run_multi calls on_tick", dict(agent=Single())),
                ("markets is empty", dict(markets={})),
                ("'sol' and 'again' are the same market", dict(markets=dict(markets, again=(self.hyper, self.sol)))),
                ("clock_delay_ms", dict(clock_delay_ms=-1)),
                ("order_latency_ms", dict(order_latency_ms=-1)),
                ("execute_time", dict(execute_time=-1))):
            with self.subTest(error), self.assertRaisesRegex(Exception, error):
                Runner().dry_run_multi(**dict(dict(markets=markets, agent=Recorder(), no_download=True), **args))
        self.assertFalse(self.sol.market_stream_ready)
        self.assertEqual(Runner().feed_stats, {})
        sessions = self.run_multi(Recorder(), end_time=START + DAY)
        self.assertEqual([s.stream_ready for s in sessions.values()], [True, True])

    def test_first_bar_starts_at_a_multiple_of_the_interval(self):
        trades = [(START + (60 * i + half) * SEC, price)
                  for i in range(60, 720) for half, price in ((0, 100.0 + i % 7), (30, 103.0 + i % 3))]

        def expected(begin, end, width):
            bars = {}
            for time, price in trades:
                if begin // (width * SEC) * width * SEC <= time < end:
                    bars.setdefault(time // (width * SEC) * width, []).append(price)
            return [(t, p[0], max(p), min(p), p[-1], len(p)) for t, p in bars.items()]

        def rows(df):
            return [(int(r["timestamp"].replace(tzinfo=timezone.utc).timestamp()), r["open"], r["high"], r["low"],
                     r["close"], r["count"]) for r in df.rows(named=True)]

        widths = (1, 10, 30, 45, 60, 90, 300, 3600)
        # 02:30:47.5 is no multiple of any of them.
        begin = START + (2 * 3600 + 30 * 60 + 47) * SEC + SEC // 2
        for width in widths:
            with self.subTest(width=width):
                end = begin + 5 * max(width, 60) * SEC
                self.assertEqual(rows(self.sol.ohlcv(begin, end, width)), expected(begin, end, width))

        seen = []

        class Bars(Recorder):
            def on_tick(self, sessions, name, side, price, size):
                now = sessions[name].timestamp
                if now % (7 * 60 * SEC) == 30 * SEC and START + 6 * 3600 * SEC < now:
                    for width in widths:
                        seen.append((width, now, rows(sessions[name].ohlcv(width, 3))))

        self.run_multi(Bars(), {"sol": (self.hyper, self.sol)}, end_time=START + 8 * 3600 * SEC)
        self.assertGreater(len(seen), 50)
        for width, now, bars in seen:
            # Bars hold the trades before now, so the last one contains the microsecond before it.
            first = ((now - 1) // (width * SEC) - 2) * width * SEC
            self.assertEqual(bars, expected(first, now, width), (width, now))

    def test_missing_days_come_with_a_command(self):
        import warnings
        class Counter:
            ticks = 0
            def on_tick(self, session, side, price, size):
                self.ticks += 1
        def run(**period):
            agent = Counter()
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                Runner().back_test(exchange=self.bitbank, market=market, agent=agent, **period)
            return agent.ticks, [str(w.message) for w in caught]
        with temporary_directory() as root:
            set_data_root(root)
            try:
                market = self.bitbank.open_market("XRP/JPY")
                day = lambda n: datetime.fromtimestamp((START + n * DAY) / SEC, timezone.utc)
                command = """rbot-ai sync '{"exchange": "bitbank", "symbol": "XRP/JPY", "start": "%s", "end": "%s"}'"""
                wanted = command % (day(0).date(), day(1).date())
                period = dict(start_time=START, end_time=START + 2 * DAY)
                with self.assertRaisesRegex(RuntimeError, "no trades of this market are stored") as error:
                    run(**period)
                self.assertIn(wanted, str(error.exception))
                self.assertIn("(data folder: " + root, str(error.exception))
                with self.assertRaisesRegex(RuntimeError, '"start": "YYYY-MM-DD"'):
                    run()
                with self.assertRaisesRegex(RuntimeError, "'x' lacks 2 day") as error:
                    self.run_multi(Recorder(), {"x": (self.bitbank, market)}, end_time=START + 2 * DAY)
                self.assertIn(wanted, str(error.exception))
                folder = next(Path(root).rglob("ARCHIVE"))
                rows = 100
                pq.write_table(pa.table(dict(
                    timestamp=[START + i * SEC for i in range(rows)], order_side=["Buy", "Sell"] * (rows // 2),
                    price=[100.0, 99.0] * (rows // 2), size=[1.0] * rows, id=list(map(str, range(rows))))),
                    folder / f"xrp_jpy-{day(0):%Y%m%d}.parquet")
                market = self.bitbank.open_market("XRP/JPY")
                ticks, messages = run(start_time=START, end_time=START + DAY)
                self.assertEqual((ticks > 0, messages), (True, []))
                self.assertEqual(run(), (ticks, []))
                same, messages = run(start_time=START - DAY, end_time=START + 3 * DAY)
                self.assertEqual((same, len(messages)), (ticks, 1))
                self.assertIn("not stored, 3 day(s): ", messages[0])
                self.assertIn(command % (day(-1).date(), day(2).date()), messages[0])
            finally:
                set_data_root(self.root)

    def test_a_runner_can_be_used_again(self):
        class Agent:
            def __init__(self):
                self.calls = []
            def on_init(self, session):
                session.clock_interval_sec = 3600
            def on_clock(self, session, clock):
                self.calls.append(clock)
                session.market_order("Buy" if len(self.calls) % 2 else "Sell", "1")
            def on_tick(self, session, side, price, size):
                self.calls.append((session.timestamp, side, price, size))
        runner = Runner()
        def run(runner, start, end):
            agent = Agent()
            session = runner.back_test(exchange=self.hyper, market=self.sol, agent=agent,
                                       start_time=start, end_time=end - 1)
            return agent.calls, session.total_profit
        whole = run(Runner(), START, END)
        self.assertEqual(sum(type(call) is int for call in whole[0]), 47)
        self.assertEqual(run(runner, START, END), whole)
        self.assertEqual(run(runner, START, END), whole)
        # An earlier period, and a run of several markets in between.
        runner.back_test_multi(markets={"sol": (self.hyper, self.sol)}, agent=Recorder(),
                               start_time=START + DAY, end_time=END)
        self.assertEqual(run(runner, START, START + DAY), run(Runner(), START, START + DAY))

    def test_a_period_without_stored_days_is_an_error(self):
        class Agent:
            def on_tick(self, *args):
                raise AssertionError("no trade is in the period")
        def error(**period):
            with self.assertRaises(RuntimeError) as caught:
                Runner().back_test(exchange=self.bitbank, market=self.xrp, agent=Agent(), **period)
            return str(caught.exception)
        day = lambda n: datetime.fromtimestamp((START + n * DAY) / SEC, timezone.utc)
        today = START + 4 * DAY
        for period in (dict(start_time=today), dict(start_time=today, end_time=today + DAY),
                       dict(start_time=today, end_time=today)):
            message = error(**period)
            self.assertIn(f"The stored days are {day(0):%Y%m%d} to {day(1):%Y%m%d} (UTC)", message)
        self.assertIn("after it has ended", error(start_time=today, end_time=today))
        self.assertIn('"start": "%s", "end": "%s"' % (day(3).date(), day(3).date()),
                      error(start_time=START + 3 * DAY, end_time=today - 1))
        self.assertIn('"start": "%s", "end": "%s"' % (day(-2).date(), day(-2).date()),
                      error(start_time=START - 2 * DAY, end_time=START - DAY))
        self.assertIn("no trades are stored for this period", error(end_time=START - DAY))
        self.assertIn("end_time is before start_time", error(start_time=END, end_time=START - 1))

    def test_a_damaged_day_stops_back_test(self):
        class Agent:
            ticks = 0
            def on_tick(self, *args):
                self.ticks += 1
        source = next(p for p in Path(self.root).rglob("ARCHIVE") if p.parent.parent.name == "xrp_jpy")
        files = sorted(source.glob("*.parquet"))
        data = files[1].read_bytes()
        middle = bytearray(data)
        for i in range(4, len(data) // 2):
            middle[i] ^= 0xff
        for damaged in (data[:len(data) // 2], bytes(middle)):
            with self.subTest(size=len(damaged)), temporary_directory() as root:
                set_data_root(root)
                try:
                    self.bitbank.open_market("XRP/JPY")
                    folder = next(Path(root).rglob("ARCHIVE"))
                    shutil.copy(files[0], folder)
                    (folder / files[1].name).write_bytes(damaged)
                    market = self.bitbank.open_market("XRP/JPY")
                    run = lambda agent, end: Runner().back_test(
                        exchange=self.bitbank, market=market, agent=agent, start_time=START, end_time=end)
                    # The good day alone still works.
                    good = Agent()
                    run(good, START + DAY - 1)
                    self.assertEqual(good.ticks, 480 - 1)
                    with self.assertRaisesRegex(RuntimeError, "incomplete.*" + files[1].name):
                        run(Agent(), END - 1)
                finally:
                    set_data_root(self.root)

    def test_clock_interval_must_agree(self):
        class Agent(Recorder):
            def on_init(self, sessions):
                sessions["sol"].clock_interval_sec = 60
                sessions["eth"].clock_interval_sec = 300
        with self.assertRaisesRegex(RuntimeError, "clock_interval_sec differs"):
            self.run_multi(Agent())

    def test_damaged_archive_is_an_error(self):
        with temporary_directory() as root:
            set_data_root(root)
            try:
                broken = self.bitbank.open_market("ETH/JPY")
                folder = next(Path(root).rglob("ARCHIVE"))
                for day in (START, START + DAY):
                    date = datetime.fromtimestamp(day / SEC, timezone.utc).strftime("%Y%m%d")
                    (folder / f"eth_jpy-{date}.parquet").write_bytes(b"broken")
                broken = self.bitbank.open_market("ETH/JPY")
                with self.assertRaisesRegex(RuntimeError, "market 'broken'"):
                    self.run_multi(Recorder(), {"broken": (self.bitbank, broken)})
            finally:
                set_data_root(self.root)


if __name__ == "__main__":
    unittest.main()
