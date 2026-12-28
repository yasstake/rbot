"""Records of runs, trial counts, and studies, with synthetic archives. No network access."""
import contextlib
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import warnings
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import rbot
from rbot import Hyperliquid, Logger, Runner, Study, runs, set_data_root, study

SEC = 1_000_000
DAY = 86400 * SEC
DAYS = 14
START = (int(datetime.now(timezone.utc).timestamp() * 1e6) // DAY - DAYS - 2) * DAY
END = START + DAYS * DAY


def price(day, hour):
    """Low in even hours, high in odd ones. The swing differs by day."""
    return 100 if hour % 2 == 0 else 110 + day % 3


class Swing:
    """Buys low and sells high. `flip` does the opposite and loses."""

    def __init__(self, low=101, size=1, flip=False, crash=False):
        self.params = dict(low=low, size=size, flip=flip)
        self.crash = crash
        self.updates = []

    def on_tick(self, session, side, price, size):
        if self.crash:
            raise KeyError("AKfake")
        if side == "Buy":
            return  # the price just changed, and the bid is still the old one
        cheap = (price < self.params["low"]) != self.params["flip"]
        if cheap and session.position <= 0:
            session.market_order("Buy", self.params["size"])
        elif not cheap and session.position > 0:
            session.market_order("Sell", self.params["size"])

    def on_update(self, session, order):
        self.updates.append((order.update_time, str(order.status), str(order.order_side), Decimal(str(order.execute_price))))


class Calls(Swing):
    """Does something else in the middle of the run, as another process could."""
    hook = None

    def __init__(self, hook=None, **params):
        super().__init__(**params)
        self.hook = hook

    def on_init(self, session):
        if self.hook:
            self.hook()


class Sees(Swing):
    def __init__(self, **params):
        super().__init__(**params)
        self.times = []

    def on_tick(self, session, *args):
        self.times.append(session.timestamp)

    def on_backtest_trade(self, trade):
        self.times.append(trade.time)


class Swings:
    """The same for back_test_multi."""

    def __init__(self):
        self.params = dict(low=101)

    def on_tick(self, sessions, name, side, price, size):
        session = sessions[name]
        if side == "Buy":
            return
        if price < 101 and session.position <= 0:
            session.market_order("Buy", 1)
        elif price >= 101 and session.position > 0:
            session.market_order("Sell", 1)


def quiet():
    return contextlib.redirect_stderr(io.StringIO())


class RunsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory(**(
            dict(ignore_cleanup_errors=True) if os.name == "nt" and sys.version_info >= (3, 10) else {}))
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        set_data_root(str(cls.root))
        fills = cls.root / "node_fills_by_block"
        for day in range(DAYS):
            folder = fills / str(day)
            folder.mkdir(parents=True)
            for hour in range(24):
                lines = []
                for i in range(12):
                    time = (START + day * DAY + (hour * 3600 + i * 300) * SEC) // 1000
                    events = []
                    for n, coin in enumerate(("SOL", "ETH")):
                        tid = day * 1000 + hour * 12 + i + n * 1_000_000
                        fill = dict(coin=coin, px=str(price(day, hour)), sz="5", side="BA"[i % 2], time=time + n,
                                    tid=tid, crossed=True, oid=tid)
                        events += [["0xt", fill], ["0xm", dict(fill, crossed=False)]]
                    lines.append(json.dumps(dict(local_time="", block_time="", block_number=i, events=events)))
                (folder / str(hour)).write_text("\n".join(lines))
        cls.exchange = Hyperliquid()
        cls.sol = cls.exchange.open_market("SOL/USDC:USDC")
        cls.eth = cls.exchange.open_market("ETH/USDC:USDC")
        for market in (cls.sol, cls.eth):
            assert {r["status"] for r in market.import_node_fills(str(fills))} == {"archived"}

    def setUp(self):
        if runs.path().exists():
            runs.path().unlink()

    def back_test(self, agent, days=(0, 2), **kwargs):
        with quiet():
            return Runner().back_test(exchange=self.exchange, market=self.sol, agent=agent,
                                      start_time=START + days[0] * DAY, end_time=START + days[1] * DAY - 1, **kwargs)

    def new_study(self, name="s", **kwargs):
        return Study(name, **dict(dict(
            exchange=self.exchange, market=self.sol, start=START, evaluate_from=START + 6 * DAY,
            holdout_from=START + 11 * DAY, end=END - DAY), **kwargs))

    def approved(self, s, **kwargs):
        p = s.propose(**dict(dict(change="c", reason="r", tries=5, code=True,
                                  params=dict(low=dict(min=100, max=105), size=[1], flip=[True, False])), **kwargs))
        s.approve(p["id"], "yes")
        return p["id"]

    def test_the_log_and_the_history_tell_what_ran(self):
        log = str(self.root / "one.log")
        session = self.back_test(Swing(), log_file=log, note="first", evaluate_from=START + DAY)
        info = session.run_info
        self.assertEqual((info["mode"], info["note"], info["agent"]["name"]), ("back_test", "first", "Swing"))
        self.assertEqual(info["agent"]["params"], dict(low=101, size=1, flip=False))
        self.assertEqual(info["agent"]["file"], "test_runs.py")
        self.assertEqual(set(info["environment"]), {"rbot", "python", "catalog"})  # nothing about the computer
        self.assertEqual(len(info["agent"]["git"]["commit"]) if info["agent"]["git"] else 40, 40)
        self.assertEqual(info["period"], [START, START + 2 * DAY])
        market, = info["markets"]
        self.assertEqual((market["data"]["days"], market["data"]["missing_days"]), (2, []))
        self.assertEqual(len(market["data"]["fingerprint"]), 64)
        self.assertEqual(market["maker_fee"], str(self.sol.config.maker_fee))
        result = info["result"]
        self.assertEqual((result["status"], result["error"]), ("completed", None))
        self.assertEqual(Decimal(result["total_profit"]), session.total_profit)
        self.assertEqual(result["trials"], dict(strategy=1, market=1, evaluate=1))
        saved = Logger()
        saved.restore(log)
        self.assertEqual(saved.run_info, info)
        self.assertEqual(session.log.run_info, info)
        kept = runs.get_run(info["run_id"])
        self.assertEqual(kept["result"]["markets"]["SOL/USDC:USDC"]["daily"], result["daily"])
        self.assertEqual(runs.list_runs()[0]["run_id"], info["run_id"])

    def test_every_own_file_of_a_strategy_counts(self):
        source = {
            "bot.py": "import json, orders, pkg.tools, polars\nfrom signals import breakout\n"
                      "class Bot:\n    params = dict(n=3)\n    def on_tick(self, s, side, price, size):\n"
                      "        import lazy\n        return breakout(price), orders.buy(), pkg.tools.f(), lazy.X\n",
            "signals.py": "def breakout(p): return p\ndef unused(): return 1\n",
            "orders.py": "import importlib, deep\nimportlib.import_module('named')\ndef buy(): return deep.X\n",
            "deep.py": "X = 1\n", "lazy.py": "import missing_library\nX = 1\n", "named.py": "import bot\nX = 1\n",
            "pkg/__init__.py": "X = 1\n", "pkg/tools.py": "from . import near\nfrom .sub.far import X\ndef f(): return X\n",
            "pkg/near.py": "X = 1\n", "pkg/sub/far.py": "from ..near import X\n", "other.py": "X = 1\n"}
        script = ("import sys, json; sys.path.insert(0, sys.argv[1])\nimport bot, rbot\n"
                  "about = rbot.describe_agent(bot.Bot())\n"
                  "print('lazy' in sys.modules, json.dumps(about), sep='\\n')")

        def start(change=None, text=""):
            folder = Path(tempfile.mkdtemp(dir=self.root))
            for name, body in source.items():
                (folder / name).parent.mkdir(parents=True, exist_ok=True)
                (folder / name).write_text(body + (text if name == change else ""))
            return folder, subprocess.Popen([sys.executable, "-I", "-c", script, str(folder)], stdout=subprocess.PIPE,
                                            stderr=subprocess.DEVNULL, text=True)

        def read(started):
            folder, process = started
            loaded, about = process.communicate(timeout=60)[0].splitlines()[-2:]
            self.assertEqual(loaded, "False")  # describing imports nothing
            self.assertNotIn(folder.name, about)
            return json.loads(about)

        base = read(start())
        self.assertEqual(set(base["files"]), {*source} - {"other.py"})
        self.assertEqual((base["not_compared"], base["file"]), ([], "bot.py"))
        cases = [(name, "Y = 2\n") for name in source] + [("deep.py", "# a comment\n"),
                                                           ("deep.py", "import importlib\ndef g(x): importlib.import_module(x)\n")]
        found = []
        for i in range(0, len(cases), 4):
            found += [read(p) for p in [start(*case) for case in cases[i:i + 4]]]
        for (name, text), about in zip(cases, found):
            with self.subTest(name=name, text=text):
                # Unused lines of the agent's own file do not count, the period may be there.
                same = name in ("bot.py", "other.py") or text.startswith("#")
                self.assertEqual(about["code_sha256"] == base["code_sha256"], same)
                self.assertEqual({k for k in base["files"] if base["files"][k] != about["files"][k]}, {name} - {"other.py"})
        self.assertEqual(found[-1]["not_compared"], ["import_module in deep.py"])

    def test_modules_imported_by_a_call_count_or_are_named(self):
        script = ("import sys, json; sys.path.insert(0, sys.argv[1])\nimport rbot, pkg.bot, strategy\n"
                  "print(json.dumps([rbot.describe_agent(m.Bot()) for m in (strategy, pkg.bot)]))")

        def start(call, x):
            folder = Path(tempfile.mkdtemp(dir=self.root))
            (folder / "pkg").mkdir()
            body = ("import importlib\nfrom importlib import import_module as load\nBASE = 'pkg'\n"
                    "class Bot:\n    def on_tick(self, *args): return %s.X\n" % call)
            for name, text in {"strategy.py": body, "pkg/__init__.py": "", "pkg/bot.py": body,
                               "pkg/signal.py": "X = %d\n" % x}.items():
                (folder / name).write_text(text)
            return subprocess.Popen([sys.executable, "-I", "-c", script, str(folder)], stdout=subprocess.PIPE,
                                    stderr=subprocess.DEVNULL, text=True)

        named = ["import_module in strategy.py"], ["import_module in pkg/bot.py"]
        clear = [], []
        cases = [("importlib.import_module('.signal', 'pkg')", clear), ("load('.signal', package='pkg')", clear),
                 ("load(name='pkg.signal')", clear), ("load('.signal', __package__)", (named[0], [])),
                 ("load('.signal', BASE)", named), ("load(BASE + '.signal')", named), ("load(*args)", named),
                 ("__import__('signal', globals(), locals(), [], 1)", named)]
        for i in range(0, len(cases), 2):
            started = [(case, [start(case[0], x) for x in (1, 22)]) for case in cases[i:i + 2]]
            for (call, unclear), processes in started:
                old, new = [json.loads(p.communicate(timeout=60)[0].splitlines()[-1]) for p in processes]
                for a, b, expected in zip(old, new, unclear):
                    with self.subTest(call=call, file=a["file"]):
                        self.assertEqual(a["not_compared"], expected)
                        if not expected:
                            self.assertIn("pkg/signal.py", a["files"])
                            self.assertNotEqual(a["code_sha256"], b["code_sha256"])
        cell = {"__name__": "__main__"}
        exec("import importlib\nclass Bot:\n    def on_tick(self, *args): return importlib.import_module('x')", cell)
        self.assertEqual(rbot.describe_agent(cell["Bot"]())["not_compared"], ["import_module in Bot.on_tick"])

    def test_the_valued_profit_matches_the_fills(self):
        agent = Swing()
        session = self.back_test(agent, days=(0, 3), evaluate_from=START + DAY)
        result, fee = session.run_info["result"], self.sol.config.taker_fee
        cash = position = peak = worst = Decimal(0)
        fills = [(t, s, p) for t, status, s, p in agent.updates if status == "Filled"]
        self.assertEqual(result["fills"], len(fills))
        self.assertGreater(len(fills), 60)
        by_day = {}
        # Fills happen at trades, and the price changes with the hour, so every trade is checked.
        for step in range(3 * 288):
            now = START + step * 300 * SEC
            for time, side, at in fills:
                if time == now:
                    sign = 1 if side == "Buy" else -1
                    cash -= at * sign + at * fee
                    position += sign
            equity = cash + position * price(step // 288, step // 12 % 24)
            peak = max(peak, equity)
            worst = max(worst, peak - equity)
            by_day[step // 288] = equity
        self.assertEqual(Decimal(result["marked_profit"]), equity)
        self.assertEqual(Decimal(result["max_drawdown"]), worst)
        self.assertEqual([Decimal(row[1]) for row in result["daily"]], list(by_day.values()))
        parts = result["periods"]
        self.assertEqual(Decimal(parts["explore"]["marked_profit"]), by_day[0])
        for key in ("marked_profit", "total_profit", "profit", "orders", "fills"):
            total = sum(Decimal(str(parts[part][key])) for part in ("explore", "evaluate"))
            self.assertEqual(total, Decimal(str(result[key])), key)
        # Splitting the report changes no order.
        other = Swing()
        self.back_test(other, days=(0, 3), record=False)
        self.assertEqual(agent.updates, other.updates)

    def test_a_failed_run_keeps_its_status_but_not_the_message(self):
        log = str(self.root / "failed.log")
        with self.assertRaises(KeyError):
            self.back_test(Swing(crash=True), log_file=log)
        saved = Logger()
        saved.restore(log)
        self.assertEqual((saved.run_info["result"]["status"], saved.run_info["result"]["error"]), ("failed", "KeyError"))
        self.assertEqual((runs.list_runs()[0]["status"], runs.list_runs()[0]["error"]), ("failed", "KeyError"))
        self.assertNotIn(b"AKfake", Path(log).read_bytes() + runs.path().read_bytes())

        class Stop(Swing):
            def on_tick(self, *args):
                raise KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            self.back_test(Stop())
        self.assertEqual(runs.list_runs()[0]["status"], "interrupted")

    def test_settings_are_counted_once(self):
        def trials(*args, **kwargs):
            return self.back_test(*args, **kwargs).run_info["result"]["trials"]
        self.assertEqual(trials(Swing())["strategy"], 1)
        self.assertEqual(trials(Swing(), days=(1, 3))["strategy"], 1)  # the same setting again
        self.assertEqual(trials(Swing(low=102))["strategy"], 2)
        with self.assertRaises(KeyError):
            self.back_test(Swing(low=103, crash=True))  # showed no result
        self.assertIsNone(trials(Swing(low=104), record=False))
        Renamed = type("Renamed", (Swing,), {"extra": 1})
        renamed = Renamed()
        self.assertEqual(trials(renamed), dict(strategy=1, market=3, evaluate=None))
        self.assertEqual(trials(Swing(), days=(5, 6))["market"], 1)  # other data
        a, b = (r["run_id"] for r in runs.list_runs(agent="Swing")[-1:] + runs.list_runs(agent="Swing")[-3:-2])
        compared = runs.compare_runs(a, b)
        self.assertEqual((compared["not_comparable"], compared["params"]), ([], dict(low=dict(base=101, candidate=102))))
        self.assertEqual(compared["candidate_minus_base"]["SOL/USDC:USDC"]["orders"], "0")
        self.assertIn("period", runs.compare_runs(a, runs.list_runs()[0]["run_id"])["not_comparable"])

    def test_several_processes_write_at_once(self):
        code = ("from rbot import runs, set_data_root; import json, sys; set_data_root(sys.argv[1])\n"
                "for i in range(20):\n"
                "    run = '%s-%d' % (sys.argv[2], i)\n"
                "    runs.start(json.dumps(dict(run_id=run, started_at='', mode='back_test', period=[1, 2], note=None,\n"
                "        agent=dict(name='a', params=dict(i=run)), fill_model=None, settings=dict(evaluate_from=None),\n"
                "        markets=[dict(name='s', exchange='x', production=True, category='c', symbol='s', maker_fee='0',\n"
                "                      taker_fee='0', market_order_price_slip='0')])))\n"
                "    runs.finish(run, json.dumps(dict(status='completed')))\n")
        jobs = [subprocess.Popen([sys.executable, "-I", "-c", code, str(self.root), str(n)], stderr=subprocess.PIPE)
                for n in range(4)]
        for job in jobs:
            self.assertEqual((job.communicate()[1], job.returncode)[1], 0)
        with sqlite3.connect(str(runs.path())) as db:
            self.assertEqual(db.execute("SELECT count(*), count(DISTINCT config) FROM runs WHERE status='completed'")
                             .fetchone(), (80, 80))

    def test_a_history_that_cannot_be_written_does_not_change_the_run(self):
        good, bad = Swing(), Swing()
        self.back_test(good)
        with patch.object(runs, "start", side_effect=sqlite3.OperationalError("full")):
            self.assertIsNone(self.back_test(bad).run_info["result"].get("trials"))
        self.assertEqual(good.updates, bad.updates)

    def test_a_back_test_stops_if_the_holdout_cannot_be_checked(self):
        self.back_test(Swing())
        runs.path().unlink()
        with sqlite3.connect(str(runs.path())) as db:
            db.execute("CREATE TABLE runs(run_id TEXT)")  # no study was ever saved
        db.close()
        self.back_test(Swing(), record=False)
        runs.path().unlink()
        self.new_study()
        db = sqlite3.connect(str(runs.path()), isolation_level=None)
        try:
            db.execute("BEGIN EXCLUSIVE")
            with patch.object(runs, "TIMEOUT", 0.1), self.assertRaisesRegex(RuntimeError, "Try again"):
                self.back_test(Swing(), days=(10, 12), record=False)
        finally:
            db.close()
        runs.path().write_bytes(b"no database" * 100)
        for record in (True, False):
            with self.assertRaisesRegex(RuntimeError, "move it away"):
                self.back_test(Swing(), record=record)

    def test_every_market_has_its_own_record(self):
        markets = {"SOL": (self.exchange, self.sol), "ETH": (self.exchange, self.eth)}
        with quiet():
            sessions = Runner().back_test_multi(markets=markets, agent=Swings(), start_time=START,
                                                end_time=START + 2 * DAY, log_file=str(self.root / "multi.log"),
                                                evaluate_from=START + DAY, order_latency_ms=250)
        for name, session in sessions.items():
            saved = Logger()
            saved.restore(str(self.root / ("multi-%s.log" % name)))
            info = saved.run_info
            self.assertEqual(info, session.run_info)
            self.assertEqual((info["market"], len(info["markets"])), (name, 2))
            self.assertEqual(info["fill_model"]["order_latency_ms"], 250)
            self.assertEqual(Decimal(info["result"]["total_profit"]), session.total_profit)
            self.assertGreater(info["result"]["periods"]["evaluate"]["fills"], 0)
        self.assertEqual(len(runs.list_runs()), 1)
        self.assertEqual(set(runs.list_runs()[0]["markets"]), {"SOL", "ETH"})

    def test_a_study_needs_approval_and_stays_in_scope(self):
        s = self.new_study()
        with quiet():
            with self.assertRaisesRegex(PermissionError, "no approved proposal"):
                s.run(Swing())
            proposal = s.propose("lower the limit", "it buys too late", 2, params=dict(low=[101, 102], size=[1], flip=[False]),
                                 code=True)
            self.assertIn("lower the limit", proposal["text"])
            with self.assertRaises(PermissionError):
                s.run(Swing())  # proposed only
            with self.assertRaisesRegex(ValueError, "quote"):
                s.approve(proposal["id"], " ")
            s.approve(proposal["id"], "yes, try it")
            with self.assertRaisesRegex(PermissionError, "low=103"):
                s.run(Swing(low=103))
            self.assertEqual(runs.list_runs(), [])
            s.run(Swing())
            s.run(Swing())  # a repeat uses no try
            s.run(Swing(low=102))
            narrow = s.propose("higher limits", "r", 2, params=dict(low=dict(min=103, max=104)))
            with self.assertRaisesRegex(PermissionError, "tries are used"):
                s.run(Swing(low=103))
            s.approve(narrow["id"], "ok")

            class Other(Swing):
                def on_tick(self, *args):
                    super().on_tick(*args)
            with self.assertRaisesRegex(PermissionError, "the code is new"):
                s.run(Other(low=103))
            with self.assertRaisesRegex(PermissionError, "size=2"):
                s.run(Swing(low=103, size=2))
            s.run(Swing(low=103))
            s.reject(narrow["id"], "stop")
            with self.assertRaises(PermissionError):
                s.run(Swing(low=104))
        report = s.report()
        self.assertEqual([(p["state"], p["used"], p["user_words"]) for p in report["proposals"]],
                         [("approved", 2, "yes, try it"), ("rejected", 1, "stop")])
        self.assertEqual((report["trials"], len(report["candidates"])), (3, 3))

    def test_a_study_from_the_first_try_to_the_holdout(self):
        s = self.new_study()
        self.approved(s)
        with quiet():
            bad = s.run(Swing(flip=True))
            self.assertFalse(bad["passes"] or bad["checks"]["explore_profit"])
            self.assertIn("No candidate passes", bad["next_step"])
            good = s.run(Swing(), note="buy low")
            self.assertTrue(good["passes"], good)
            self.assertEqual((good["explore"]["days"], good["evaluate"]["days"], good["trials"]), (6, 5, 2))
            self.assertIn("final()", good["next_step"])
            # Nobody else may look at the holdout, recorded or not.
            for record in (True, False):
                with self.assertRaisesRegex(ValueError, "holds back"):
                    self.back_test(Swing(), days=(10, 12), record=record)
            self.back_test(Swing(), days=(9, 11))
            for agent, words, error in ((Swing(), "", PermissionError), (Swing(low=105), "yes", ValueError),
                                        (Swing(flip=True), "yes", ValueError)):
                with self.assertRaises(error):
                    s.final(agent, words)
            final = s.final(Swing(), "yes, open it")
            self.assertTrue(final["held_up"])
            self.assertEqual(final["days"], 3)
            self.assertEqual(s.final(Swing(), "again")["profit"], final["profit"])
            s.run(Swing(low=102))
            with self.assertRaisesRegex(ValueError, "another candidate"):
                s.final(Swing(low=102), "yes")
        report = s.report()
        self.assertIn("dry_run", report["next_step"])
        self.assertEqual((report["holdout"]["state"], report["holdout"]["settings_that_saw_it"]), ("used", 1))
        json.dumps(report, allow_nan=False)
        with self.assertRaisesRegex(ValueError, "exists with another"):
            self.new_study(max_trials=500)
        self.assertEqual(self.new_study().report(), report)

    def test_no_run_reaches_into_the_holdout(self):
        hold = START + 11 * DAY

        def last(days=(10, 12), **kwargs):
            agent = Sees()
            self.back_test(agent, days=days, execute_time=86400, **kwargs)
            return max(agent.times)
        self.assertGreaterEqual(last(), hold)  # the time counts from the end of the warm-up
        self.new_study()
        for record in (True, False):
            self.assertEqual(last(record=record), hold - 300 * SEC)
        study.release("s")
        self.assertGreaterEqual(last(), hold)

    def test_parallel_runs_cannot_share_the_holdout_or_a_try(self):
        s = self.new_study(max_trials=3)
        self.approved(s, tries=2)
        errors = []

        def attempt(call, *args):
            def hook():
                try:
                    call(*args)
                except (ValueError, PermissionError) as error:
                    errors.append(str(error))
            return hook
        with quiet():
            s.run(Calls())
            # The second and last approved try is taken by a run that has not ended.
            s.run(Calls(attempt(s.run, Calls(low=103)), low=102))
            self.assertRegex(errors.pop(), "tries are used")
            # So is the last try of the study, whatever is approved.
            wide = s.propose("c", "r", 1, code=True, params=dict(low=[104], size=[1], flip=[False]))
            s.approve(wide["id"], "yes")
            with sqlite3.connect(str(runs.path())) as db:
                db.execute("UPDATE proposals SET body=replace(body, '\"tries\": 1', '\"tries\": 9')")
            db.close()
            s.run(Calls(attempt(s.run, Calls(low=105)), low=104))
            self.assertRegex(errors.pop(), "all 3 tries.*1 of them by runs that have not ended")
            self.assertEqual((s.report()["trials"], s.report()["unfinished"]), (3, []))
            # A failed run gives the holdout back. One that goes on keeps it.
            def fail():
                raise KeyError("x")
            with self.assertRaises(KeyError):
                s.final(Calls(fail), "yes")
            s.final(Calls(attempt(s.final, Calls(low=102), "yes")), "yes")
            self.assertRegex(errors.pop(), "taken by another candidate")
            self.assertEqual(errors, [])
            self.assertEqual(s.report()["final"]["params"]["low"], 101)
            self.assertEqual(s.report()["holdout"]["settings_that_saw_it"], 1)

    def test_a_final_run_that_saw_data_binds_its_candidate(self):
        class Stops(Swing):
            stop = False

            def on_tick(self, *args):
                if Stops.stop:
                    raise KeyboardInterrupt
                super().on_tick(*args)
        s = self.new_study()
        self.approved(s)
        with quiet():
            s.run(Stops())
            s.run(Stops(low=102))
            # The hash of the code covers `stop`, so it changes on neither side of a comparison here.
            with patch.object(study.Study, "_candidate", staticmethod(
                    lambda agent, report: next(r for r in report["candidates"] if r["params"] == agent.params))):
                Stops.stop = True
                with self.assertRaises(KeyboardInterrupt):
                    s.final(Stops(), "yes")
                with self.assertRaisesRegex(ValueError, "taken by another candidate"):
                    s.final(Stops(low=102), "yes")
                with self.assertRaises(KeyboardInterrupt):
                    s.final(Stops(), "yes")
                self.assertEqual(len(s.report()["unfinished"]), 2)

    def test_a_final_run_without_a_record_binds_its_candidate(self):
        def stop():
            raise KeyboardInterrupt
        s = self.new_study()
        self.approved(s)
        with quiet():
            s.run(Calls())
            s.run(Calls(low=102))
            with patch.object(runs, "start", side_effect=sqlite3.OperationalError("full")):
                with self.assertRaises(KeyboardInterrupt):
                    s.final(Calls(stop), "yes")
            with self.assertRaisesRegex(ValueError, "taken by another candidate"):
                s.final(Calls(low=102), "yes")
            self.assertEqual(s.final(Calls(), "yes")["params"]["low"], 101)
        self.assertEqual(s.report()["unfinished"], [])

    def test_another_run_of_the_candidate_does_not_free_the_holdout(self):
        s = self.new_study()
        self.approved(s)

        def fail():
            raise KeyError("x")

        def stop():
            # Saved in the history, and over before it saw data. The outer run is not in the history.
            with self.assertRaises(KeyError):
                s.final(Calls(fail), "yes")
            raise KeyboardInterrupt
        save, calls = runs.start, []

        def start(text):
            calls.append(text)
            broken = patch.object(runs, "config_hash", side_effect=sqlite3.OperationalError("full"))
            with broken if len(calls) == 1 else contextlib.nullcontext():
                save(text)
        with quiet():
            s.run(Calls())
            s.run(Calls(low=102))
            with patch.object(runs, "start", start), self.assertRaises(KeyboardInterrupt):
                s.final(Calls(stop), "yes")
            self.assertEqual((len(calls), len(s.report()["unfinished"])), (2, 1))
            with self.assertRaisesRegex(ValueError, "taken by another candidate"):
                s.final(Calls(low=102), "yes")

    def test_the_same_setting_at_once_is_one_try(self):
        s = self.new_study()
        self.approved(s, tries=3)
        seen = []

        def state():
            report = s.report()
            seen.append((report["proposals"][0]["used"], report["trials_left"]))

        def fail():
            raise KeyError("x")

        def twin():
            state()
            s.run(Calls(state))
            state()
        with quiet():
            s.run(Calls(twin))
            state()
            self.assertEqual(seen, [(1, 49)] * 4)
            # If one of them fails, the other still pays.
            def failing_twin():
                with self.assertRaises(KeyError):
                    s.run(Calls(fail, low=102))
            s.run(Calls(failing_twin, low=102))
            state()
        self.assertEqual(seen[-1], (2, 48))

    def test_the_same_setting_runs_again_without_a_try_left(self):
        for name, limit, tries in (("study", 1, 1), ("proposal", 9, 1)):
            s = self.new_study(name, max_trials=limit)
            self.approved(s, tries=tries)
            other = ValueError if limit == 1 else PermissionError

            def twin():
                s.run(Calls())
                with self.assertRaises(other):
                    s.run(Calls(low=102))
            with quiet():
                s.run(Calls(twin))
                s.run(Calls())
                with self.assertRaises(other):
                    s.run(Calls(low=102))
            report = s.report()
            self.assertEqual((report["trials"], report["proposals"][0]["used"], report["unfinished"]), (1, 1, []))
            self.assertEqual(len(report["candidates"][0]["run_ids"]), 3)
            study.release(name)
            runs.path().unlink()

    def test_names_of_markets_are_part_of_the_setting(self):
        def pair(sol, eth):
            return {sol: (self.exchange, self.sol), eth: (self.exchange, self.eth)}

        def trials(markets):
            with quiet():
                sessions = Runner().back_test_multi(markets=markets, agent=Swings(), start_time=START,
                                                    end_time=START + DAY)
            info = next(iter(sessions.values())).run_info
            return info["run_id"], info["result"]["trials"]["market"]
        first, count = trials(pair("buy", "sell"))
        self.assertEqual(count, 1)
        self.assertEqual(trials(pair("sell", "buy"))[1], 2)
        self.assertEqual(trials(pair("buy", "sell"))[1], 2)
        arguments = dict(exchange=None, market=None, require_approval=False)
        self.new_study(markets=pair("buy", "sell"), **arguments)
        with self.assertRaisesRegex(ValueError, "exists with another"):
            self.new_study(markets=pair("sell", "buy"), **arguments)
        # So does their order, because an agent can take the first one.
        turned = dict(reversed(list(pair("buy", "sell").items())))
        self.assertEqual(trials(turned)[1], 3)
        with self.assertRaisesRegex(ValueError, "exists with another"):
            self.new_study(markets=turned, **arguments)
        # The same market twice cannot be matched with the other run.
        twice, _ = trials({"a": (self.exchange, self.sol), "b": (self.exchange, self.sol)})
        self.assertIn("duplicate_markets", runs.compare_runs(twice, twice)["not_comparable"])
        self.assertEqual(runs.compare_runs(first, first)["not_comparable"], [])

    def test_the_slippage_can_be_chosen_and_is_recorded(self):
        common = dict(start_time=START)

        def single(**kwargs):
            with quiet():
                return Runner().back_test(exchange=self.exchange, market=self.sol, agent=Swing(),
                                          end_time=START + DAY - 1, **common, **kwargs)

        def multi(**kwargs):
            with quiet():
                return Runner().back_test_multi(markets={"SOL": (self.exchange, self.sol), "ETH": (self.exchange, self.eth)},
                                                agent=Swings(), end_time=START + DAY, **common, **kwargs)

        def seen(session, name="SOL"):
            market, = [m for m in session.run_info["markets"] if m["name"].startswith(name)]
            filled = session.log.orders.filter(session.log.orders["status"] == "Filled")
            return market["market_order_price_slip"], [round(p, 4) for p in filled["execute_price"].to_list()[:2]]

        plain = single()
        self.assertEqual(seen(plain), ("0.0002", [100.0003, 109.9998]))
        wide = single(market_order_price_slip=0.5)
        self.assertEqual(seen(wide), ("0.5", [100.5001, 109.5]))
        self.assertEqual(seen(single(market_order_price_slip=0))[0], "0")
        ids = [s.run_info["run_id"] for s in (plain, wide, single(market_order_price_slip=Decimal("0.50")),
                                              single(market_order_price_slip="0.00020"))]
        with runs._open() as db:
            configs = [db.execute("SELECT config FROM runs WHERE run_id=?", (i,)).fetchone()[0] for i in ids]
        self.assertEqual((configs[0] == configs[3], configs[1] == configs[2], configs[0] == configs[1]), (True, True, False))
        self.assertEqual(runs.compare_runs(*ids[:2])["not_comparable"], ["costs"])
        self.assertEqual(seen(single())[0], "0.0002")  # not kept for the next run

        for latency in (0, 100):
            sessions = multi(market_order_price_slip={"SOL": "0.5"}, order_latency_ms=latency)
            slips = {name: seen(session, name)[0] for name, session in sessions.items()}
            self.assertEqual((slips["SOL"], slips["ETH"]), ("0.5", seen(multi()["ETH"], "ETH")[0]))
            self.assertEqual(seen(sessions["SOL"])[1][1], 109.5)
        for call, value, error in ((single, -1, "0 or positive"), (multi, {"SOL": -1}, "0 or positive"),
                                   (multi, {"BTC": 1}, "'BTC', which is not in markets")):
            with self.assertRaisesRegex(Exception, error):
                call(market_order_price_slip=value)
        # A sale at a price of zero or less ends the run instead of entering the profit.
        for call, value in ((single, 200), (multi, {"SOL": 200})):
            with self.assertRaisesRegex(ValueError, "market_order_price_slip 200 is not below the price"):
                call(market_order_price_slip=value)

    def test_a_study_keeps_its_slippage(self):
        with quiet():
            result = self.new_study(require_approval=False, market_order_price_slip=0.50).run(Swing())
        market, = runs.get_run(result["run_ids"][0])["markets"]
        self.assertEqual(market["market_order_price_slip"], "0.5")
        self.new_study(require_approval=False, market_order_price_slip=Decimal("0.5"))
        with self.assertRaisesRegex(ValueError, "another split, market or fill model"):
            self.new_study(require_approval=False)
        with self.assertRaisesRegex(ValueError, "unknown arguments: order_latency_ms"):
            self.new_study(order_latency_ms=1)

    def test_runs_of_another_length_or_with_a_missing_parameter(self):
        def run(**kwargs):
            agent = Swings()
            agent.params.update(kwargs.pop("params", {}))
            with quiet():
                sessions = Runner().back_test_multi(markets={"SOL": (self.exchange, self.sol)}, agent=agent,
                                                    start_time=START, end_time=START + DAY, **kwargs)
            return next(iter(sessions.values())).run_info["run_id"]
        base = run()
        compared = runs.compare_runs(run(execute_time=3600), run(execute_time=7200))
        self.assertEqual((compared["not_comparable"], compared["candidate_minus_base"]), (["execute_time", "replayed"], {}))
        # The same request can end early.
        early = run()
        with runs._open(write=True) as db:
            db.execute("UPDATE runs SET result=json_set(result, '$.last_time', 1) WHERE run_id=?", (early,))
        self.assertEqual(runs.compare_runs(base, early)["not_comparable"], ["replayed"])
        compared = runs.compare_runs(base, run(params=dict(limit=None)))
        self.assertEqual((compared["not_comparable"], compared["params"]), ([], dict(limit=dict(candidate=None))))
        self.assertEqual((compared["same_code"], compared["changed_files"]), (True, []))
        with runs._open(write=True) as db:
            db.execute("UPDATE runs SET info=json_set(info, '$.agent.files.\"part.py\"', 'x') WHERE run_id=?", (early,))
        self.assertEqual(runs.compare_runs(base, early)["changed_files"], ["part.py"])
        with runs._open(write=True) as db:
            db.execute("UPDATE runs SET info=json_remove(info, '$.agent.files') WHERE run_id=?", (early,))
        self.assertIsNone(runs.compare_runs(base, early)["changed_files"])

    def test_a_try_is_paid_together_with_its_result(self):
        s = self.new_study()
        self.approved(s)

        def state():
            report = s.report()
            return report["proposals"][0]["used"], report["trials_left"], len(report["unfinished"])
        with quiet():
            # The history fails at the end or at the start: the agent ran, so the try stays taken.
            for name in ("_trials", "config_hash"):
                with patch.object(runs, name, side_effect=sqlite3.OperationalError("full")):
                    with self.assertRaisesRegex(RuntimeError, "try stays taken"):
                        s.run(Swing())
            self.assertEqual(state(), (1, 49, 2))
            finish, states = runs.finish, []

            def killed(*args):
                finish(*args)
                states.append(state())
                study.clear_unfinished("s")
                states.append(state())
                raise KeyboardInterrupt
            with patch.object(runs, "finish", killed):
                s.run(Swing())
            self.assertEqual(states, [(1, 49, 2), (1, 49, 0)])
            with patch.object(runs, "finish", side_effect=sqlite3.OperationalError("full")):
                with self.assertRaisesRegex(RuntimeError, "stays bound"):
                    s.final(Swing(), "yes")
            s.run(Swing(low=102))
            with self.assertRaisesRegex(ValueError, "taken by another candidate"):
                s.final(Swing(low=102), "yes")
            self.assertTrue(s.final(Swing(), "yes")["held_up"])
        self.assertEqual(state(), (2, 48, 0))

    def test_the_first_trade_an_observer_saw_binds_its_candidate(self):
        class Observer(Swing):
            def on_backtest_trade(self, *args):
                if os.environ.get("STOP_AT_TRADE"):
                    raise KeyError("x")

        class Observers(Swings):
            def __init__(self, low):
                self.params = dict(low=low)

            on_backtest_trade = Observer.on_backtest_trade
        for name, kind, other in (("one", Observer, {}), ("two", Observers, dict(
                exchange=None, market=None, markets={"SOL": (self.exchange, self.sol)}))):
            s = self.new_study(name, require_approval=False, **other)
            with quiet():
                s.run(kind(low=101))
                s.run(kind(low=102))
                with patch.dict(os.environ, STOP_AT_TRADE="1"), self.assertRaises(KeyError):
                    s.final(kind(low=101), "yes", force=True)
                with self.assertRaisesRegex(ValueError, "taken by another candidate"):
                    s.final(kind(low=102), "yes", force=True)
            study.release(name)
            runs.path().unlink()

    def test_an_old_run_does_not_remove_the_place_of_a_new_one(self):
        s = self.new_study()
        number = self.approved(s)

        def other_final():
            s.final(Calls(), "yes")
            with runs._open(write=True) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM running").fetchone()[0], 0)
                s._reserve(db, "run", Calls(low=103), number)
            raise KeyError("x")
        with quiet():
            s.run(Calls())
            with self.assertRaises(KeyError):
                s.final(Calls(other_final), "yes")
        self.assertEqual([r["kind"] for r in s.report()["unfinished"]], ["run"])
        places = []
        for old in (None, 10 ** 18, None):
            with runs._open(write=True) as db:
                if old:  # left by an earlier version
                    db.execute("INSERT INTO running(id, study) VALUES(?, 'other')", (old,))
                places.append(s._reserve(db, "run", Calls(low=104), number))
                db.execute("DELETE FROM running")
        self.assertEqual(places[1:], [10 ** 18 + 1, 10 ** 18 + 2])
        self.assertLess(places[0], 100)  # no clock, which can go back

    def test_a_refused_run_leaves_the_log_alone(self):
        self.new_study()
        log = self.root / "kept.log"
        files = [log, self.root / "kept-SOL.log"]
        for file in files:
            file.write_text("before")
        with quiet():
            with self.assertRaisesRegex(ValueError, "holds back"):
                self.back_test(Swing(), days=(10, 12), log_file=str(log))
            with self.assertRaisesRegex(ValueError, "holds back"):
                Runner().back_test_multi(markets={"SOL": (self.exchange, self.sol)}, agent=Swings(), log_file=str(log),
                                         start_time=START + 10 * DAY, end_time=START + 12 * DAY)
        self.assertEqual([f.read_text() for f in files], ["before"] * 2)
        self.assertEqual(sorted(self.root.glob("kept*")), sorted(files))

    def test_a_back_test_of_unknown_days_is_refused(self):
        with quiet():
            market, = self.back_test(Swing()).run_info["markets"]
        run = json.dumps(dict(mode="back_test", period=None, markets=[market]))
        self.assertIsNone(runs.check_holdout(run))
        self.new_study()
        with self.assertRaisesRegex(ValueError, "could not be read"):
            runs.check_holdout(run)
        self.assertIsNone(runs.check_holdout(run.replace("SOL", "ETH")))

    def test_live_runs_are_not_the_same_data(self):
        self.back_test(Swing())
        with runs._open(write=True) as db:
            row = db.execute("SELECT run_id, info FROM runs").fetchone()
            info = dict(json.loads(row["info"]), mode="dry_run_multi", period=None)
            info["markets"][0]["data"] = None
            db.execute("UPDATE runs SET mode='dry_run', start=NULL, end=NULL, info=?", (json.dumps(info),))
        compared = runs.compare_runs(row["run_id"], row["run_id"])
        self.assertEqual((compared["not_comparable"], compared["candidate_minus_base"]), (["period", "data"], {}))
        with runs._open() as db:
            self.assertTrue(db.in_transaction)  # all counts of one answer see the same state

    def test_the_daily_position_is_that_of_its_own_day(self):
        class Overnight(Swing):
            def on_tick(self, session, side, price, size):
                hour = session.timestamp // (3600 * SEC) % 24
                if hour == 23 and session.position <= 0:
                    session.market_order("Buy", 1)

            def on_clock(self, session, time):
                pass
        class Sells(Overnight):
            def on_tick(self, session, side, price, size):
                last = session.timestamp % DAY == DAY - 300 * SEC
                if last and session.position > 0:
                    session.limit_order("Sell", 99, 1)  # fills at the first trade of the next day
                elif not last:
                    super().on_tick(session, side, price, size)
        self.assertEqual([row[2] for row in self.back_test(Overnight()).run_info["result"]["daily"]], ["1", "1"])
        self.assertEqual(self.back_test(Sells(), days=(0, 1)).run_info["result"]["daily"][0][2], "1")
        daily = self.back_test(Sells()).run_info["result"]["daily"]
        self.assertEqual(daily[0][2], "1")

    def test_orders_settle_without_the_next_trade(self):
        class Last(Swing):
            """Sends orders at one trade only. `reverse` answers each fill with the opposite order."""
            def __init__(self, at, orders, reverse=False):
                super().__init__()
                self.at, self.orders, self.reverse, self.count, self.seen = at, orders, reverse, 0, []

            def on_init(self, session):
                session.clock_interval_sec = 300
                if self.at is None:
                    session.limit_order("Buy", 90, 1)

            def on_clock(self, session, time):
                self.seen.append((self.count, session.position))

            def on_tick(self, session, side, price, size):
                self.count += 1
                if self.count == self.at:
                    for order in self.orders:
                        session.market_order(order, 1)

            def on_update(self, session, order):
                super().on_update(session, order)
                if self.reverse:
                    session.market_order("Sell" if str(order.order_side) == "Buy" else "Buy", 1)

        trades = self.back_test(Last(-1, []), days=(0, 1)).run_info["result"]["trades"]
        # The last trade of the data: the fills belong to the result.
        agent = Last(trades, ["Buy", "Buy"])
        session = self.back_test(agent, days=(0, 1))
        result = session.run_info["result"]
        self.assertEqual((session.position, result["fills"], result["position"]), (2, 2, "2"))
        self.assertEqual(len(agent.updates), 2)
        # on_clock comes before the next trade and knows the position.
        agent = Last(10, ["Buy", "Buy"])
        self.back_test(agent, days=(0, 1))
        self.assertEqual([p for n, p in agent.seen if n in (9, 10)], [0, 2])
        # Answering every fill with an order must not trade forever at one moment, and counts to the end.
        agent = Last(10, ["Buy"], reverse=True)
        result = self.back_test(agent, days=(0, 1)).run_info["result"]
        # Per trade: before it, after on_clock, with it and after on_tick.
        self.assertLessEqual(len(agent.updates), 4 * trades)
        self.assertEqual(result["fills"], len(agent.updates) + 1)
        # Orders of on_init are told once the agent starts.
        agent = Last(None, [])
        session = self.back_test(agent, days=(0, 1))
        self.assertEqual([u[1] for u in agent.updates], ["New"])
        self.assertEqual(len(session.buy_orders), 1)

    def test_the_fill_model_tells_how_orders_settle(self):
        info = self.back_test(Swing(), days=(0, 1)).run_info
        self.assertEqual(info["fill_model"]["orders_settle"], "at_once")
        old = dict(info, fill_model={k: v for k, v in info["fill_model"].items() if k != "orders_settle"})
        self.assertNotEqual(runs.config_hash(info), runs.config_hash(old))
        args = dict(markets={"sol": (self.exchange, self.sol)}, start_time=START, end_time=START + DAY)
        with quiet():
            delayed = Runner().back_test_multi(agent=Swings(), **args)["sol"].run_info
        self.assertNotIn("orders_settle", delayed["fill_model"])

    def test_saved_text_holds_no_key(self):
        fake = "AKfake-12345"
        s = self.new_study()
        with patch.dict(os.environ, {"FAKE_API_KEY": fake}), quiet():
            p = s.propose("use " + fake, fake, 1, code=True, params=dict(
                low=[101], size=[1], flip=[False], label=[fake]))
            s.approve(p["id"], "yes " + fake)
            s.run(Swing(), note="with " + fake)
        self.assertNotIn(fake.encode(), runs.path().read_bytes())
        self.assertEqual(runs.list_runs()[0]["note"], "with ***")
        # JSON writes these characters in another way.
        odd = 'AK"\\fake\u9375-12345'
        with patch.dict(os.environ, {"FAKE_API_KEY": odd}):
            p = s.propose("c", "r", 1, params={"label": [odd], odd: [dict(x=odd)]})
        self.assertEqual(p["params"], {"label": ["***"], "***": [dict(x="***")]})
        self.assertNotIn("12345", json.dumps(s.report()["proposals"]))

    @unittest.skipIf(os.name == "nt", "the home folder cannot be moved")
    def test_keys_of_the_key_file_are_masked_too(self):
        fake, test_key = "AKfile-12345", "AKfile-test-1"
        with tempfile.TemporaryDirectory() as home, patch.dict(os.environ, HOME=home), quiet():
            os.environ.pop("RBOT_PUBLIC_ONLY", None)
            self.assertEqual(rbot.mask_secrets("with " + fake), "with " + fake)
            file = Path(home) / ".rusty-bot/.env"
            file.parent.mkdir()
            # A key can be added while the process runs.
            file.write_text("BYBIT_API_KEY=%s\nBYBIT_API_SECRET_TEST='%s'\nPLACE=Hokkaido-1\n" % (fake, test_key))
            agent = Swing()
            agent.params.update(account=fake, label=["x" + test_key], names={fake: 1}, place="Hokkaido-1")
            log = Path(home) / "run.log"
            Runner().back_test(exchange=self.exchange, market=self.sol, agent=agent, start_time=START,
                               end_time=START + DAY - 1, log_file=str(log), note="with %s and %s" % (fake, test_key))
            saved = b"".join(p.read_bytes() for p in Path(home).glob("run*")) + runs.path().read_bytes()
            self.assertIn(b"Hokkaido-1", saved)
            self.assertNotIn(b"AKfile", saved)
            self.assertEqual(runs.list_runs()[0]["note"], "with *** and ***")
            # Promises never to read the keys. This holds for the whole process, so ask another one.
            code = "import rbot, sys; print(rbot.mask_secrets(sys.argv[1]))"
            shown = subprocess.run([sys.executable, "-I", "-c", code, fake], env=dict(os.environ, RBOT_PUBLIC_ONLY="1"),
                                   capture_output=True, text=True, check=True).stdout
            self.assertEqual(shown.strip(), fake)

    def test_a_killed_run_keeps_its_place_until_it_is_cleared(self):
        s = self.new_study()
        number = self.approved(s)
        with quiet():
            s.run(Swing())
            s.run(Swing(low=102))
            with runs._open(write=True) as db:
                s._reserve(db, "final", Swing(), None)
                s._reserve(db, "run", Swing(low=103), number)
            report = s.report()
            self.assertEqual((report["trials_left"], report["proposals"][0]["used"]), (47, 3))
            self.assertEqual([r["kind"] for r in report["unfinished"]], ["final", "run"])
            json.dumps(report, allow_nan=False)
            with self.assertRaisesRegex(ValueError, "clear_unfinished"):
                s.final(Swing(low=102), "yes")
            study.clear_unfinished("s")
            self.assertEqual((s.report()["trials_left"], s.report()["unfinished"]), (48, []))
            self.assertEqual(s.final(Swing(low=102), "yes")["params"]["low"], 102)

    def test_a_setting_that_cannot_be_told_apart_is_never_a_repeat(self):
        class Weighted(Swing):
            def __init__(self, weights):
                super().__init__()
                self.params["weights"] = weights
        s = self.new_study()
        self.approved(s, tries=2, params=dict(low=[101], size=[1], flip=[False]))
        with quiet():
            for n in range(2):
                self.assertEqual(s.run(Weighted([n] * 101))["trials"], n + 1)
            with self.assertRaisesRegex(PermissionError, "tries are used"):
                s.run(Weighted([1] * 101))
            for weights in ([1] * 101, "x" * 201):
                with self.assertRaisesRegex(ValueError, "not recorded completely: weights"):
                    s.final(Weighted(weights), "yes", force=True)
            p = s.propose("c", "r", 2, params=dict(weights=[[1, 2]]))
            s.approve(p["id"], "yes")
            with self.assertRaisesRegex(PermissionError, "cannot be checked: weights"):
                s.run(Weighted([1] * 101))
            s.run(Weighted([1, 2]))
            self.assertTrue(s.final(Weighted([1, 2]), "yes")["held_up"])

    def test_a_study_ends_and_can_be_given_up(self):
        s = self.new_study(max_trials=2, require_approval=False)
        with quiet():
            s.run(Swing(flip=True))
            last = s.run(Swing(flip=True, low=102))
            self.assertIn("did not work", last["next_step"])
            with self.assertRaisesRegex(ValueError, "tries of study"):
                s.run(Swing(flip=True, low=103))
            study.release("s")
            self.back_test(Swing(), days=(10, 12))
            with self.assertRaises(ValueError):
                study.release("s")
        with self.assertRaisesRegex(ValueError, "lacks"):
            self.new_study("early", start=START - DAY)
        self.assertEqual(study.luck(1, 30), 0)
        self.assertAlmostEqual(study.luck(100, 100), 0.2531, 3)  # expected maximum of 100 normal values: 2.5

    def test_a_study_on_two_markets(self):
        markets = {"SOL": (self.exchange, self.sol), "ETH": (self.exchange, self.eth)}
        s = self.new_study(exchange=None, market=None, markets=markets, order_latency_ms=0, require_approval=False)
        with quiet():
            row = s.run(Swings())
        self.assertTrue(row["passes"], row)
        info = runs.get_run(row["run_ids"][0])
        total = sum(Decimal(m["marked_profit"]) for m in info["result"]["markets"].values())
        self.assertEqual(Decimal(row["explore"]["profit"]) + Decimal(row["evaluate"]["profit"]), total)

    def test_ai_tools_read_the_same_history(self):
        from rbot.ai.capabilities import get_capabilities
        from rbot.ai.research import compare_runs, get_study, list_runs
        self.assertEqual(list_runs(source="runner")["items"], [])
        self.assertEqual(get_study(), dict(schema_version=1, items=[]))
        s = self.new_study()
        self.approved(s)
        with quiet():
            s.run(Swing())
            s.run(Swing(low=102))
        items = list_runs(source="runner", limit=1)
        self.assertEqual((items["next_offset"], items["items"][0]["trials"]["market"]), (1, 2))
        ids = [r["run_id"] for r in list_runs(source="runner")["items"]]
        self.assertEqual(compare_runs(ids[1], ids[0])["trials_now"]["candidate"]["market"], 2)
        self.assertEqual(compare_runs(ids[0], "f" * 64)["status"], "INCOMPARABLE")
        self.assertEqual(compare_runs(ids[1][:8], ids[0])["params"], dict(low=dict(base=101, candidate=102)))
        self.assertEqual(get_study("s")["trials"], 2)
        self.assertEqual(get_study()["items"][0]["name"], "s")
        topic = get_capabilities("improve_strategy")
        self.assertIn("Never approve for the user", " ".join(topic["steps"]))
        compile(topic["example"], "example_study.py", "exec")

    def test_the_example_strategy_decides_on_a_thin_market(self):
        # One trade in five minutes: most minutes have no bar. The price changes every hour.
        from rbot.ai.capabilities import get_capabilities
        source = get_capabilities("improve_strategy")["example"]
        example = {}
        exec(re.search(r"class BreakoutAgent:.*?(?=\ndef main)", source, re.S).group(), example)
        orders = []

        class Watched(example["BreakoutAgent"]):
            def on_update(self, session, order):
                orders.append((order.create_time - START) / (60 * SEC))

        self.back_test(Watched(dict(bars=30, size="1")), days=(0, 1))
        self.assertEqual(len(orders), 23)  # at every change of the price
        self.assertGreaterEqual(orders[0], 30)


if __name__ == "__main__":
    warnings.simplefilter("error", ResourceWarning)
    unittest.main()
