"""Exercise the installed extension without exchange credentials or network access."""

import unittest
from types import SimpleNamespace

from rbot import Binance, Bitbank, Bybit, ExecuteMode, FeeType, MarketConfig, Session


class OfflineSessionTest(unittest.TestCase):
    def setUp(self):
        self.config = MarketConfig(
            "BTC/JPY", "offline", "spot", "BTCJPY",
            "BTC", "JPY", "JPY", "JPY",
            0.01, 0.01, 0.1, 0.001, 0.001, FeeType.Home,
        )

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

        exchange = SimpleNamespace(production=False, get_open_orders=unavailable)
        with self.assertRaisesRegex(TimeoutError, "offline sync failure"):
            Session(exchange, SimpleNamespace(config=self.config), ExecuteMode.Real)

    def test_simulated_limit_orders(self):
        exchange = SimpleNamespace(production=False)
        market = SimpleNamespace(config=self.config)
        for mode in (ExecuteMode.BackTest, ExecuteMode.Dry):
            with self.subTest(mode=mode):
                session = Session(exchange, market, mode)
                buy, = session.limit_order("Buy", 100, 2)
                sell, = session.limit_order("Sell", 110, 1)
                self.assertEqual((buy.order_price, buy.order_size), (100, 2))
                self.assertEqual((sell.order_price, sell.order_size), (110, 1))
                self.assertNotEqual(buy.order_id, sell.order_id)
                self.assertEqual(session.position, 0)
                self.assertFalse(session.expire_order(5))


if __name__ == "__main__":
    unittest.main()
