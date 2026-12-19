"""Fixed research model. Runner provides the ordered tape, never sends orders."""
from collections import deque
from decimal import Decimal as D
from datetime import datetime, timezone

HOUR = 3600_000000


class Portfolio:
    def __init__(self, plan):
        self.initial = self.cash = self.peak = D(plan["capital"])
        self.quantity = D(plan["quantity"])
        self.fee = D(plan["fee_bps"]) / 10000
        self.slip = D(plan["slippage_bps"]) / 10000
        self.hold = plan["hold_hours"] * HOUR
        self.position = self.fees = self.drawdown = self.cost = self.realized = D(0)
        self.orders = []
        self.pending = None
        self.completed = self.fill_count = 0
        self.months = {}

    def order(self, trade, side, reason):
        self.pending = dict(order_id=str(len(self.orders)+1), side=side,
                            reason=reason, timestamp_us=trade.time, fills=[])
        self.orders.append(self.pending)

    def update(self, trade, signal):
        t, price = trade.time, trade.price
        if not self.pending:
            if self.position and t >= self.exit_time:
                self.order(trade, "Sell", {"holding_period_elapsed": True})
            elif not self.position and signal:
                self.order(trade, "Buy", signal)
        if self.pending:
            buy = self.pending["side"] == "Buy"
            fill = price * (1+self.slip if buy else 1-self.slip)
            remaining = self.quantity-self.position if buy else self.position
            size = min(remaining, trade.size)
            value = size*fill
            fee = value*self.fee
            if buy:
                if self.cash < value+fee:
                    raise ValueError("INSUFFICIENT_SIMULATED_CAPITAL")
                self.cash -= value+fee
                self.cost += value+fee
                self.position += size
                if size == remaining:
                    self.exit_time = t+self.hold
            else:
                self.cash += value-fee
                basis = self.cost*size/self.position
                self.realized += value-fee-basis
                self.cost -= basis
                self.position -= size
                self.completed += int(not self.position)
            self.fill_count += 1
            if self.fill_count > 10000:
                raise ValueError("FILL_LIMIT")
            self.fees += fee
            self.pending["fills"].append(dict(trade_id=trade.id, timestamp_us=t,
                tick_price=str(price), tick_size=str(trade.size), tick_side=str(trade.order_side),
                price=str(fill), size=str(size), fee=str(fee),
                cash=str(self.cash), position=str(self.position)))
            if size == remaining:
                self.pending = None
        self.equity = self.cash+self.position*price
        self.peak = max(self.peak,self.equity)
        self.drawdown = max(self.drawdown,(self.peak-self.equity)/self.peak)
        day = t//(24*HOUR)
        if day != getattr(self,"day",None):
            self.day = day
            self.month = datetime.fromtimestamp(t//1000000,timezone.utc).strftime("%Y-%m")
        self.months[self.month] = self.equity

    def report(self):
        previous = self.initial
        monthly = {}
        for month, value in self.months.items():
            monthly[month] = str(value-previous)
            previous = value
        return dict(orders=self.orders, completed=self.completed, fees=str(self.fees),
                    net_realized=str(self.realized), unrealized=str(self.equity-self.initial-self.realized),
                    return_ratio=str(self.equity/self.initial-1), max_drawdown=str(self.drawdown),
                    monthly_net=monthly, open_size=str(self.position), pending=bool(self.pending))


class Replay:
    def __init__(self, plan, first, split, stop):
        self.plan = plan
        self.first, self.split, self.stop = first, split, stop
        self.highs = deque(maxlen=plan["lookback"])
        self.periods = {k: [Portfolio(plan),Portfolio(plan)] for k in ("explore","evaluate")}
        self.count = 0
        self.hour = None
        self.previous = None

    def on_backtest_trade(self, trade):
        # Only Binance IDs are guaranteed consecutive. Other archives retain
        # their verified file order when timestamps tie.
        key = (trade.time, int(trade.id) if self.plan.get("exchange", "binance") == "binance" else self.count)
        if not self.first <= trade.time < self.stop or self.previous and key <= self.previous:
            raise ValueError("INVALID_TICK_ORDER")
        self.previous = key
        self.count += 1
        hour = trade.time//HOUR
        signal = None
        accepted = False
        if hour != self.hour:
            if self.hour is not None and hour == self.hour+1:
                if len(self.highs)==self.highs.maxlen and self.close > max(self.highs):
                    signal = dict(last_trade_id=self.last_id, close=str(self.close),
                                  prior_high=str(max(self.highs)), buy_size=str(self.buy),
                                  total_size=str(self.total))
                    accepted = (hour % 24 in self.plan["hours_utc"] and
                                self.plan["min_buy_pct"]*self.total <= self.buy*100
                                < self.plan.get("max_buy_pct",101)*self.total)
                self.highs.append(self.high)
            else:
                self.highs.clear()
            self.hour = hour
            self.buy = self.total = D(0)
            self.high = trade.price
        self.high = max(self.high,trade.price)
        self.close = trade.price
        self.last_id = trade.id
        self.total += trade.size
        if trade.order_side == "Buy":
            self.buy += trade.size
        period = "explore" if trade.time < self.split else "evaluate"
        base, candidate = self.periods[period]
        base.update(trade,signal)
        candidate.update(trade,signal if accepted else None)

    def result(self):
        return {k:dict(base=a.report(),candidate=b.report()) for k,(a,b) in self.periods.items()}
