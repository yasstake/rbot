"""Exercise the installed extension without exchange credentials or network access."""

import inspect
from decimal import Decimal
import os
from unittest.mock import patch
import tempfile
import unittest
from types import SimpleNamespace

from rbot import OrderStatus, MarketCatalog, Binance, Bitbank, Bybit, Hyperliquid, ExecuteMode, ExchangeConfig, FeeType, MarketConfig, Runner, Session, set_data_root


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
        with tempfile.TemporaryDirectory() as root:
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
            with tempfile.TemporaryDirectory() as other_root:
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
        with tempfile.TemporaryDirectory() as directory:
            set_data_root(directory)
            market = Hyperliquid().open_market("BTC/USDC:USDC")
            self.assertFalse(market.market_stream_ready)
            with self.assertRaisesRegex(RuntimeError, "trades_range.*unsupported"):
                market._download_range(0, 0, False)

    def test_ccxt_identity(self):
        exchange = Bybit()
        config = ExchangeConfig.open_exchange_market("bybit", "BTC/USDT")
        config.trade_symbol = "ETHUSDT"
        self.assertFalse(exchange.capabilities(config)["limit_order"]["supported"])
        with self.assertRaisesRegex(RuntimeError, "not found market"):
            exchange.capabilities("BTCUSDT")
        market = SimpleNamespace(config=ExchangeConfig.open_exchange_market("bybit", "BTC/USDT"))
        agent = SimpleNamespace(on_tick=lambda *args: None)
        with self.assertRaisesRegex(RuntimeError, "archive.*spot archive"):
            Runner().dry_run(exchange=exchange, market=market, agent=agent)

    def test_shared_bindings(self):
        with tempfile.TemporaryDirectory() as directory:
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

    def test_open_order_sync_failure(self):
        def unavailable(config):
            raise TimeoutError("offline sync failure")

        directory = tempfile.TemporaryDirectory()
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
