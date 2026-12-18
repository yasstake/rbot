"""Exercise the installed extension without exchange credentials or network access."""

import unittest
from types import SimpleNamespace

from rbot import ExecuteMode, FeeType, MarketConfig, Session


class OfflineSessionTest(unittest.TestCase):
    def test_simulated_limit_orders(self):
        config = MarketConfig(
            "BTC/JPY", "offline", "spot", "BTCJPY",
            "BTC", "JPY", "JPY", "JPY",
            0.01, 0.01, 0.1, 0.001, 0.001, FeeType.Home,
        )
        exchange = SimpleNamespace(production=False)
        market = SimpleNamespace(config=config)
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
