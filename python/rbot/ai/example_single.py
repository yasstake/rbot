"""Back test an agent on one market. Data must be stored first (get_data_coverage).

Usage: python example_single.py 2026-12-20 2026-12-22  (UTC days, end day included)"""
import os
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal

os.environ["RBOT_PUBLIC_ONLY"] = "1"  # never read API keys
from rbot import Binance, Runner

SIZE = Decimal("0.001")


class TrendAgent:
    """Hold while the last close is above the mean of the last 10 one-minute bars."""

    def __init__(self):
        self.fills = []

    def on_init(self, session):
        session.clock_interval_sec = 60

    def on_clock(self, session, clock):
        closes = session.ohlcv(60, 10)["close"]
        if len(closes) < 10:
            return
        above = closes[-1] > closes.mean()
        if above and session.position <= 0:
            session.market_order("Buy", SIZE)
        elif not above and session.position > 0:
            session.market_order("Sell", SIZE)

    def on_update(self, session, order):
        if str(order.status) in ("Filled", "PartiallyFilled"):
            self.fills.append((str(order.order_side), order.execute_price, order.execute_size))


def main(start, end):
    def us(day, days=0):
        day = datetime.fromisoformat(day).replace(tzinfo=timezone.utc) + timedelta(days=days)
        return int(day.timestamp()) * 1_000_000

    binance = Binance(production=True)
    agent = TrendAgent()
    session = Runner().back_test(
        exchange=binance, market=binance.open_market("BTC/JPY"), agent=agent,
        start_time=us(start), end_time=us(end, 1) - 1)  # whole UTC days are replayed
    # total_profit: realized, after fees
    print("position", session.position, "total_profit", session.total_profit, "fills", len(agent.fills))
    return agent, session


if __name__ == "__main__":
    main(*sys.argv[1:3])
