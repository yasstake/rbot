"""Back test an agent on two exchanges. Data must be stored first (get_data_coverage).

Usage: python example_multi.py 2026-12-20 2026-12-22  (UTC days, end day included)
       python example_multi.py live 600  (live data and simulated orders for 600 seconds)"""
import os
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal

os.environ["RBOT_PUBLIC_ONLY"] = "1"  # never read API keys
from rbot import Binance, Bitbank, Runner

SIZE = Decimal("0.001")
ENTRY_BPS = 20


class SpreadAgent:
    """Sell the dearer market and buy the cheaper one. Reverse when the gap reverses."""

    def __init__(self):
        self.last, self.side, self.fills = {}, 0, []

    def on_init(self, sessions):
        for session in sessions.values():
            session.clock_interval_sec = 60

    def on_tick(self, sessions, name, side, price, size):
        self.last[name] = price
        if len(self.last) < 2 or max(s.price_age_sec for s in sessions.values()) > 5:
            return  # one of the prices is missing or stale
        if not all(s.stream_ready for s in sessions.values()):
            return  # live only: a disconnected market refuses orders
        gap_bps = (self.last["bitbank"] / self.last["binance"] - 1) * 10_000
        side = -1 if gap_bps > ENTRY_BPS else 1 if gap_bps < -ENTRY_BPS else self.side
        if side != self.side:
            size = SIZE * abs(side - self.side)  # twice the size to reverse an open position
            self.side = side
            sessions["bitbank"].market_order("Buy" if side > 0 else "Sell", size)
            sessions["binance"].market_order("Sell" if side > 0 else "Buy", size)

    def on_update(self, sessions, name, order):
        # Orders arrive after order_latency_ms, so fills come here, not from market_order.
        if str(order.status) in ("Filled", "PartiallyFilled"):
            self.fills.append((name, str(order.order_side), order.execute_price, order.execute_size))


def main(start, end):
    def us(day, days=0):
        day = datetime.fromisoformat(day).replace(tzinfo=timezone.utc) + timedelta(days=days)
        return int(day.timestamp()) * 1_000_000

    bitbank, binance = Bitbank(production=True), Binance(production=True)
    markets = {"bitbank": (bitbank, bitbank.open_market("BTC/JPY")),
               "binance": (binance, binance.open_market("BTC/JPY"))}
    agent = SpreadAgent()
    if start == "live":
        sessions = Runner().dry_run_multi(markets=markets, agent=agent, execute_time=int(end),
                                          order_latency_ms=300)
    else:
        sessions = Runner().back_test_multi(
            markets=markets, agent=agent, start_time=us(start), end_time=us(end, 1),  # end_time is exclusive
            order_latency_ms=300)
    for name, session in sessions.items():  # total_profit: realized, after fees
        print(name, "position", session.position, "total_profit", session.total_profit)
    print("fills", len(agent.fills))
    return agent, sessions


if __name__ == "__main__":
    main(*sys.argv[1:3])
