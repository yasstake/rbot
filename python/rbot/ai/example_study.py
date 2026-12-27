"""Improve a strategy step by step with rbot.Study. Data must be stored first (get_data_coverage).

Usage: python example_study.py 2026-10-01 2026-11-15 2026-12-01 2026-12-20
       (start, first evaluate day, first holdout day, last day; UTC, end day included)
The first call only prints a proposal. After the user agreed, add their answer to try it:
       python example_study.py 2026-10-01 2026-11-15 2026-12-01 2026-12-20 "yes, go ahead"
For the next idea edit PROPOSAL and SETTINGS. The study remembers the earlier tries."""
import json
import os
import sys

os.environ["RBOT_PUBLIC_ONLY"] = "1"  # never read API keys
from rbot import Binance, Study

PROPOSAL = dict(change="buy above the high of the last 30 minutes, sell below the low",
                reason="a break of the range can start a trend", tries=1, code=True,
                params=dict(bars=[30], size=["0.001"]))
SETTINGS = [(dict(bars=30, size="0.001"), "first idea: buy above the high of 30 minutes, sell below the low")]


class BreakoutAgent:
    def __init__(self, params):
        self.params = params  # recorded with every run

    def on_init(self, session):
        session.clock_interval_sec = 60
        self.first_clock = None

    def on_clock(self, session, clock):
        # A minute without trades has no bar. Wait for time to pass, not for a number of bars.
        self.first_clock = self.first_clock or clock
        if clock - self.first_clock < self.params["bars"] * 60_000_000:
            return
        bars = session.ohlcv(60, self.params["bars"] + 1)
        if len(bars) < 2:
            return
        past, close = bars[:-1], bars["close"][-1]
        if close > past["high"].max() and session.position <= 0:
            session.market_order("Buy", self.params["size"])
        elif close < past["low"].min() and session.position > 0:
            session.market_order("Sell", self.params["size"])


def main(start, evaluate_from, holdout_from, end, user_words=None):
    exchange = Binance(production=True)
    study = Study("breakout-example", exchange=exchange, market=exchange.open_market("BTC/JPY"),
                  start=start, evaluate_from=evaluate_from, holdout_from=holdout_from, end=end, max_trials=20)
    open_ones = [p for p in study.report()["proposals"] if p["state"] == "proposed" and p["change"] == PROPOSAL["change"]]
    if user_words is None:
        print(study.propose(**PROPOSAL)["text"])  # show this to the user and wait
        return study
    if open_ones:
        study.approve(open_ones[-1]["id"], user_words)
    for params, why in SETTINGS:
        result = study.run(BreakoutAgent(params), note=why)
        print(json.dumps({k: result[k] for k in ("params", "explore", "evaluate", "checks", "trials")}, indent=1))
    print(study.report()["next_step"])
    # When a candidate passes and the user agrees: study.final(BreakoutAgent(params), user_words="...")
    return study


if __name__ == "__main__":
    main(*sys.argv[1:6])
