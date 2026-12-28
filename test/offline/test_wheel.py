"""Exercise the installed extension without exchange credentials or network access."""

import inspect
from decimal import Decimal
import os
import subprocess
from unittest.mock import patch
import sys
import tempfile
import unittest
from types import SimpleNamespace

from rbot import OrderSide, OrderStatus, MarketCatalog, Binance, Bitbank, Bybit, Hyperliquid, ExecuteMode, ExchangeConfig, FeeType, Logger, MarketConfig, Runner, Session, set_data_root


def temporary_directory():
    # Markets and sessions keep their DB open, and Windows cannot delete open files.
    # The option needs Python 3.10.
    if os.name == "nt" and sys.version_info >= (3, 10):
        return tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
    return tempfile.TemporaryDirectory()


class OfflineSessionTest(unittest.TestCase):
    def setUp(self):
        self.config = MarketConfig(
            "BTC/JPY", "offline", "spot", "BTCJPY",
            "BTC", "JPY", "JPY", "JPY",
            0.01, 0.01, 0.1, 0.001, 0.001, FeeType.Home,
        )

    def test_embedded_catalog(self):
        version = MarketCatalog.version()
        self.assertRegex(version, r"^[0-9a-f]{64}$")
        for name in ("binance", "bitbank", "bybit"):
            status = MarketCatalog.status(name)
            self.assertEqual(status["source"], "embedded")
            self.assertEqual(status["version"], version)
            self.assertEqual(status["active"], len(MarketCatalog.symbols(name)))
            self.assertEqual(status["total"], len(MarketCatalog.symbols(name, active_only=False)))
        self.assertIn("BTC/USDT:USDT", MarketCatalog.symbols("bybit", "swap"))
        self.assertEqual(MarketCatalog.market("bitbank", "BCH/JPY").trade_symbol,
                         MarketCatalog.market("bitbank", "BCC/JPY").trade_symbol)
        self.assertTrue(MarketCatalog.market("bitbank", "BTC/JPY").active)
        retired = set(MarketCatalog.symbols("bybit", "spot", False)) - set(MarketCatalog.symbols("bybit"))
        caps = Bybit().capabilities(sorted(retired)[0])
        self.assertFalse(caps["market_order"]["supported"])
        self.assertIn("inactive", caps["limit_order"]["reason"])
        self.assertTrue(caps["cancel_order"]["supported"])
        with self.assertRaisesRegex(Exception, "catalog version mismatch"):
            Runner().back_test(exchange=None, market=None, agent=None, catalog_version="other")

    def test_archive_verification_is_local(self):
        from pathlib import Path
        day = 1735689600000000
        end = day + 86400000000
        with temporary_directory() as root:
            set_data_root(root)
            market = Binance().open_market("ETH/USDT")
            self.assertEqual(market.verify_data(day, end), [
                {"date": "20250101", "status": "missing", "reason": "no local archive"}
            ])
            directory = next(Path(root).rglob("ARCHIVE"))
            damaged = directory / "ETHUSDT-20250101.parquet"
            damaged.write_bytes(b"broken")
            report = market.verify_data(day + 1, end)
            self.assertEqual(report[0]["status"], "invalid")
            self.assertEqual(damaged.read_bytes(), b"broken")
            with self.assertRaisesRegex(RuntimeError, "completed UTC days"):
                market.repair_data(end, day)
            with temporary_directory() as other_root:
                set_data_root(other_root)
                fresh = Binance().open_market("ETH/USDT")
                self.assertEqual(fresh.verify_data(day, end)[0]["status"], "missing")
                self.assertEqual(market.verify_data(day, end)[0]["status"], "invalid")
            set_data_root(root)
            other = Bitbank().open_market("XRP/JPY")
            with self.assertRaisesRegex(RuntimeError, "Binance spot only"):
                other.repair_data(day, end)

    def test_order_rules(self):
        from decimal import Decimal as D
        for exchange, symbol in (("bybit", "BTC/USDT"), ("bybit", "BTC/USDT:USDT"),
                                 ("binance", "BTC/USDT"), ("bitbank", "BTC/JPY")):
            with self.subTest(exchange=exchange, symbol=symbol):
                c = MarketCatalog.market(exchange, symbol)
                c.validate_limit_order("Buy", 100, 1)
                with self.assertRaisesRegex(ValueError, "price_unit"):
                    c.validate_limit_order("Sell", 100 + c.price_unit / 2, 1)
                with self.assertRaisesRegex(ValueError, "size_unit"):
                    c.validate_market_order("Buy", 1 + c.size_unit / 2, 100)
                if c.min_cost:
                    c.validate_market_order("Buy", 1, c.min_cost)
                    with self.assertRaisesRegex(ValueError, "min_cost"):
                        c.validate_market_order("Sell", 1, c.min_cost - D("0.001"))
                self.assertEqual(c.round_price(100 + c.price_unit / 2), 100)

    def test_invalid_simulation_orders(self):
        exchange = SimpleNamespace(production=False)
        config = MarketCatalog.market("bybit", "BTC/USDT")
        for mode in (ExecuteMode.BackTest, ExecuteMode.Dry):
            s = Session(exchange, SimpleNamespace(config=config), mode)
            for price, size, reason in [(100, 0, "positive"), (100, -1, "positive"),
                                        (100.01, 1, "price_unit"), (4, 1, "min_cost")]:
                with self.assertRaisesRegex(ValueError, reason):
                    s.limit_order("Buy", price, size)
            with self.assertRaisesRegex(ValueError, "unknown order side"):
                s.limit_order("bad", 100, 1)
            self.assertEqual(len(s.limit_order("Buy", 5, 1)), 1)

    def test_order_lifecycle(self):
        self.assertEqual(str(OrderStatus.PendingNew), "PendingNew")
        self.assertEqual(str(OrderStatus.PendingCancel), "PendingCancel")
        for adapter in (Bybit, Binance, Bitbank):
            self.assertTrue(hasattr(adapter, "get_order_status"))
        config = MarketCatalog.market("bitbank", "BTC/JPY")
        with self.assertRaisesRegex(Exception, "client_order_id"):
            Bitbank().get_order_status(config, "client-id", True)
        with self.assertRaisesRegex(Exception, "empty order identifier"):
            Bitbank().get_order_status(config, "", False)

    def test_capabilities(self):
        common = {
            "board_snapshot", "board_stream", "recent_trades",
            "trade_stream", "limit_order", "market_order", "cancel_order",
            "open_orders", "account", "user_stream",
        }
        optional = {
            "archive", "client_order_id", "trades_range", "klines", "swap_quote",
            "positions", "funding", "leverage", "schedule_cancel",
        }
        for adapter, extra in [
            (Bybit, {"client_order_id", "klines"}),
            (Binance, {"archive", "client_order_id", "trades_range"}),
            (Bitbank, {"archive", "klines"}),
        ]:
            for production in (False, True):
                with self.subTest(exchange=adapter.__name__, production=production):
                    exchange = adapter(production)
                    symbol = "BTC/JPY" if adapter is Bitbank else "BTC/USDT"
                    self.config = ExchangeConfig.open_exchange_market(adapter.__name__, symbol)
                    self.assertEqual(self.config.unified_symbol, symbol)
                    caps = exchange.capabilities(self.config)
                    self.assertEqual(exchange.capabilities(symbol), caps)
                    self.assertEqual(set(caps), common | optional)
                    for key, entry in caps.items():
                        expected = key in common | extra
                        self.assertIs(entry["supported"], expected, key)
                        self.assertEqual(entry["code"], "supported" if expected else "unsupported")
                        self.assertEqual(bool(entry["reason"]), not expected)
                    self.config = ExchangeConfig.open_exchange_market("bybit", "BTC/USDT:USDT")
                    self.assertIs(exchange.capabilities(self.config)["limit_order"]["supported"],
                                  adapter is Bybit)
                    if adapter is Bybit:
                        self.assertTrue(exchange.capabilities("BTC/USDT:USDT")["archive"]["supported"])
                    self.config.trade_category = "unknown"
                    self.assertTrue(all(item["code"] == "unverified"
                                        for item in exchange.capabilities(self.config).values()))

    def test_hyperliquid_market_data(self):
        data = {"board_snapshot", "board_stream", "trade_stream", "klines"}
        declined = {"archive", "recent_trades", "trades_range", "swap_quote"}
        for production in (False, True):
            with self.subTest(production=production):
                exchange = Hyperliquid(production)
                self.assertIs(exchange.production, production)
                for symbol in ("BTC/USDC:USDC", "HYPE/USDC"):
                    caps = exchange.capabilities(symbol)
                    for key, entry in caps.items():
                        code = ("supported" if key in data
                                else "unsupported" if key in declined else "unverified")
                        self.assertEqual(entry["code"], code, (symbol, key))
                config = ExchangeConfig.open_exchange_market("hyperliquid", "BTC/USDC:USDC")
                self.assertEqual(config.trade_symbol, "BTC")
                self.assertEqual(config.price_sig_figs, 5)
                self.assertEqual(config.round_price(Decimal("95123.45")), Decimal("95123"))
                with self.assertRaisesRegex(Exception, "significant figures"):
                    config.validate_limit_order("Buy", Decimal("95123.5"), Decimal("0.001"))
                exchange.enable_order_with_my_own_risk = True
                with self.assertRaisesRegex(RuntimeError, "limit_order.*unverified"):
                    exchange.limit_order(config, "Buy", 95000, 0.001)
        with temporary_directory() as directory:
            set_data_root(directory)
            market = Hyperliquid().open_market("BTC/USDC:USDC")
            self.assertFalse(market.market_stream_ready)
            with self.assertRaisesRegex(RuntimeError, "trades_range.*unsupported"):
                market._download_range(0, 0, False)

    def test_hyperliquid_history_backtest(self):
        import json
        import sqlite3
        from contextlib import closing
        from pathlib import Path
        from datetime import datetime, timezone
        day_us = 86400_000000
        day = (int(datetime.now(timezone.utc).timestamp() * 1e6) // day_us - 3) * day_us
        with temporary_directory() as directory:
            set_data_root(directory)
            folder = Path(directory) / "node_fills_by_block" / "day"
            folder.mkdir(parents=True)
            lines = []
            for i in range(288):  # a fill every 5 minutes, both sides, plus another coin
                fill = dict(coin="SOL", px=str(100 + i % 7), sz="1.5", side="B" if i % 2 else "A",
                            time=(day // 1000) + i * 300_000 + 1, tid=i + 1, crossed=True, oid=i)
                events = [["0xtaker", fill], ["0xmaker", dict(fill, crossed=False, side="A")],
                          ["0xother", dict(fill, coin="ETH", tid=10_000 + i)]]
                lines.append(json.dumps(dict(local_time="", block_time="", block_number=i, events=events)))
            (folder / "0").write_text("\n".join(lines))

            exchange = Hyperliquid()
            market = exchange.open_market("SOL/USDC:USDC")
            self.assertEqual(market.archive_recorded(), [])
            self.assertEqual(market.stream_gaps(), [])
            (file,) = [f for f in Path(directory).rglob("*.db") if "SOL" in str(f)]
            with closing(sqlite3.connect(file)) as db, db:
                db.execute("insert into stream_gaps values (?, ?, 'candles', 2, ?, ?)", (day_us, 3 * day_us, day_us + 1, 2 * day_us))
            gap = dict(start_time=day_us, end_time=3 * day_us, filled="candles", trades=2,
                       candles_from=day_us + 1, candles_to=2 * day_us)
            self.assertEqual([market.stream_gaps(), market.stream_gaps(2 * day_us, 0)], [[gap], [gap]])
            self.assertEqual([market.stream_gaps(3 * day_us, 0), market.stream_gaps(0, day_us)], [[], []])
            reports = market.import_node_fills(str(folder.parent))
            self.assertEqual([(r["status"], r["records"], r["hours"]) for r in reports],
                             [("archived", "288", "24")])
            self.assertEqual(market.import_node_fills(str(folder))[0]["status"], "exists")
            self.assertEqual(market.archive_info, (day, day + day_us))
            with self.assertRaisesRegex(RuntimeError, "publishes a trade archive"):
                Binance().open_market("BTC/USDT").archive_recorded()

            class Agent:
                def __init__(self):
                    self.ticks = 0
                    self.seen = []
                    self.orders = []
                def on_backtest_trade(self, trade):
                    self.seen.append(trade.id)
                def on_tick(self, session, side, price, size):
                    self.ticks += 1
                    if self.ticks in (10, 200):
                        self.orders += session.market_order("Buy" if self.ticks == 10 else "Sell", Decimal("1"))
            agent = Agent()
            session = Runner().back_test(exchange=exchange, market=market, agent=agent,
                                         start_time=day, end_time=day + day_us - 1)
            self.assertEqual(agent.seen, [str(i + 1) for i in range(288)])
            self.assertEqual(agent.ticks, 287)  # the first trade warms the session up
            self.assertEqual(session.position, 0)
            self.assertEqual([o.order_side for o in agent.orders], [OrderSide.Buy, OrderSide.Sell])

            # A second run with the same log_file keeps the log of the first one.
            def logged(name):
                return Runner().back_test(exchange=exchange, market=market, agent=Agent(),
                                          start_time=day, end_time=day + day_us - 1, log_file=name)
            logs = Path(directory) / "logs"
            logs.mkdir()
            # Drop the sessions, so that Windows can delete the files.
            del session
            for _ in range(2):
                logged(str(logs / "bot"))
            names = sorted(p.name for p in logs.iterdir())
            self.assertEqual(len(names), 2)
            self.assertIn("bot.log", names)
            for name in names:
                Logger().restore(str(logs / name))
                # log.orders would need polars, which this test runs without.
                lines = [json.loads(line) for line in (logs / name).read_text().splitlines()]
                self.assertTrue(any("O" in entry for line in lines for entry in line["d"]))
            # Without the requested log nothing runs.
            with self.assertRaisesRegex(Exception, "cannot open log_file"):
                logged(str(logs / "no" / "bot"))

    def test_ccxt_identity(self):
        exchange = Bybit()
        config = ExchangeConfig.open_exchange_market("bybit", "BTC/USDT")
        config.trade_symbol = "ETHUSDT"
        self.assertFalse(exchange.capabilities(config)["limit_order"]["supported"])
        with self.assertRaisesRegex(RuntimeError, "not found market"):
            exchange.capabilities("BTCUSDT")
        market = SimpleNamespace(config=ExchangeConfig.open_exchange_market("bybit", "BTC/USDT"))
        agent = SimpleNamespace(on_tick=lambda *args: None)
        # download() skips the archive Bybit spot declares unsupported, so the
        # requirement check passes and the run reaches the (fake) market.
        with self.assertRaisesRegex(AttributeError, "open_market_stream"):
            Runner().dry_run(exchange=exchange, market=market, agent=agent)

    def test_shared_bindings(self):
        with temporary_directory() as directory:
            set_data_root(directory)
            for adapter, symbol in [(Bybit, "BTC/USDT:USDT"), (Binance, "BTC/USDT"),
                                    (Bitbank, "BTC/JPY")]:
                with self.subTest(adapter=adapter.__name__):
                    exchange = adapter()
                    market = exchange.open_market(symbol)
                    self.assertEqual(market.config.unified_symbol, symbol)
                    self.assertIsNotNone(exchange._user_feed)
                    self.assertFalse(exchange.user_stream_ready)
                    self.assertFalse(market.market_stream_ready)
                    self.assertFalse(market.board_ready)
                    self.assertIsNone(market.board_update_id)
                    with self.assertRaisesRegex(RuntimeError, "market_stream_ready"):
                        Session(exchange, market, ExecuteMode.Real)
                    for method, signature in [
                        (exchange.limit_order, "(market_config, side, price, size, client_order_id=None)"),
                        (exchange.market_order, "(market_config, side, size, client_order_id=None)"),
                        (market.ohlcv, "(start_time, end_time, window_sec)"),
                        (market.vap, "(start_time, end_time, price_unit)"),
                        (market.select_trades, "(start_time, end_time)"),
                    ]:
                        self.assertEqual(str(inspect.signature(method)), signature)
                    if adapter is not Binance:
                        with self.assertRaisesRegex(RuntimeError, "trades_range.*unsupported"):
                            market._download_range(0, 0, False)

    def test_requirements_before_io(self):
        config = ExchangeConfig.open_exchange_market("bitbank", "BTC/JPY")
        market = SimpleNamespace(config=config)
        agent = SimpleNamespace(on_tick=lambda *args: None,
                                required_capabilities=["client_order_id", "unknown"])
        for run in (Runner().back_test, Runner().dry_run, Runner().real_run):
            with self.assertRaisesRegex(RuntimeError, r"BTC/JPY.*client_order_id.*unsupported.*unknown"):
                run(exchange=Bitbank(), market=market, agent=agent)

    def test_order_permission_defaults(self):
        for adapter in (Bybit, Binance, Bitbank):
            with self.subTest(exchange=adapter.__name__):
                exchange = adapter(False)
                self.assertIs(exchange.enable_order_with_my_own_risk, False)
                for method, args in [
                    (exchange.limit_order, ("Buy", 100, 1)),
                    (exchange.market_order, ("Sell", 1)),
                    (exchange.cancel_order, ("offline-id",)),
                ]:
                    with self.assertRaisesRegex(RuntimeError, "Order feature is disabled"):
                        method(self.config, *args)

    def test_public_only_refuses_real_orders(self):
        # The setting holds for the whole process, so this needs another one.
        code = """
import os
os.environ.pop("RBOT_PUBLIC_ONLY", None)  # what a strategy may try
from types import SimpleNamespace
from rbot import Binance, Bitbank, Bybit, ExchangeConfig, ExecuteMode, Runner, Session

def refused(function, *args, **kwargs):
    try:
        function(*args, **kwargs)
    except RuntimeError as error:
        assert "RBOT_PUBLIC_ONLY" in str(error), error
    else:
        raise AssertionError("not refused")

for adapter, symbol in [(Binance, "BTC/USDT"), (Bitbank, "BTC/JPY"), (Bybit, "BTC/USDT:USDT")]:
    config = ExchangeConfig.open_exchange_market(adapter.__name__.lower(), symbol)
    for production in (False, True):
        exchange = adapter(production)
        for allowed in (False, True):
            exchange.enable_order_with_my_own_risk = allowed
            refused(exchange.limit_order, config, "Buy", 100, 1)
            refused(exchange.market_order, config, "Sell", 1)
            refused(exchange.cancel_order, config, "offline-id")
fake = SimpleNamespace(production=False, enable_order_with_my_own_risk=True, user_stream_ready=True)
market = SimpleNamespace(config=config, market_stream_ready=True)
refused(Session, fake, market, ExecuteMode.Real)
refused(Runner().real_run, exchange=fake, market=market, agent=SimpleNamespace(on_tick=print))
order, = Session(fake, market, ExecuteMode.Dry).limit_order("Buy", 100, 2)  # simulated orders still work
assert order.order_size == 2
print("PASS")
"""
        # `import rbot` fixes the setting, so removing it before the import is the only way out.
        fixed = "import rbot\n" + code
        env = dict(os.environ, RBOT_PUBLIC_ONLY="1")
        done = subprocess.run([sys.executable, "-I", "-c", fixed], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual((done.returncode, done.stdout.split()[-1:]), (0, ["PASS"]), done.stderr)

    def test_open_order_sync_failure(self):
        def unavailable(config):
            raise TimeoutError("offline sync failure")

        directory = temporary_directory()
        self.addCleanup(directory.cleanup)
        env = patch.dict(os.environ, RBOT_ORDER_DIR=directory.name, RBOT_ORDER_ACCOUNT="offline")
        env.start()
        self.addCleanup(env.stop)
        exchange = SimpleNamespace(production=False, get_open_orders=unavailable, user_stream_ready=False)
        market = SimpleNamespace(config=self.config, market_stream_ready=True)
        with self.assertRaisesRegex(RuntimeError, "user_stream_ready"):
            Session(exchange, market, ExecuteMode.Real)
        exchange.user_stream_ready = True
        with self.assertRaisesRegex(TimeoutError, "offline sync failure"):
            Session(exchange, market, ExecuteMode.Real)

    def test_simulated_limit_orders(self):
        exchange = SimpleNamespace(production=False)
        market = SimpleNamespace(config=self.config)
        for mode in (ExecuteMode.BackTest, ExecuteMode.Dry):
            with self.subTest(mode=mode):
                session = Session(exchange, market, mode)
                self.assertEqual(session.fees_by_currency, {})
                buy, = session.limit_order("Buy", 100, 2)
                sell, = session.limit_order("Sell", 110, 1)
                self.assertEqual((buy.order_price, buy.order_size), (100, 2))
                self.assertEqual((sell.order_price, sell.order_size), (110, 1))
                self.assertEqual(buy.symbol, "BTC/JPY")
                self.assertNotEqual(buy.order_id, sell.order_id)
                self.assertEqual(session.position, 0)
                self.assertFalse(session.expire_order(5))


if __name__ == "__main__":
    unittest.main()
