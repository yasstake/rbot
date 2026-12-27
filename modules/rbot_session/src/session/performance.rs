// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! Follows the profit of a session with its open position valued at the last trade. It only
//! measures: nothing here changes an order, a fill or what the agent sees.

use super::*;
use rbot_lib::common::FLOOR_DAY;
use serde_json::{json, Value};

/// Largest fall of the equity from an earlier high. Both start at 0.
#[derive(Debug, Clone, Default)]
struct Drawdown {
    peak: Decimal,
    worst: Decimal,
}

impl Drawdown {
    fn add(&mut self, equity: Decimal) {
        self.peak = self.peak.max(equity);
        self.worst = self.worst.max(self.peak - equity);
    }
}

/// Values of the session at one moment.
#[derive(Debug, Clone, Default)]
struct Totals {
    equity: Decimal,
    profit: Decimal,
    total_profit: Decimal,
    orders: i64,
    fills: i64,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Performance {
    /// Start of the evaluation. 0 without one.
    evaluate_from: MicroSec,
    /// The part before `evaluate_from`, once it is over.
    explore: Option<Value>,
    /// Values at the start of the current part.
    base: Totals,
    equity: Decimal,
    all: Drawdown,
    part: Drawdown,
    day: MicroSec,
    /// Equity and position at the end of each UTC day with trades.
    daily: Vec<(MicroSec, Decimal, Decimal)>,
}

impl Session {
    pub(crate) fn set_evaluate_from(&mut self, time: MicroSec) {
        self.performance.evaluate_from = time;
    }

    fn totals(&self) -> Totals {
        Totals {
            equity: self.performance.equity,
            profit: self.profit,
            total_profit: self.total_profit,
            orders: self.limit_buy_count + self.limit_sell_count + self.market_buy_count + self.market_sell_count,
            fills: self.fill_count,
        }
    }

    /// The part of the run since the last boundary.
    fn describe_part(&self) -> Value {
        let (now, base) = (self.totals(), &self.performance.base);
        json!({
            "profit": now.profit - base.profit,
            "total_profit": now.total_profit - base.total_profit,
            "marked_profit": now.equity - base.equity,
            "max_drawdown": self.performance.part.worst,
            "position": self.psudo_position,
            "orders": now.orders - base.orders,
            "fills": now.fills - base.fills,
        })
    }

    /// Time reached `now`. Must be called before anything of that time is handled.
    pub(super) fn reach(&mut self, now: MicroSec) {
        let start = self.performance.evaluate_from;
        if start == 0 || now < start || self.performance.explore.is_some() {
            return;
        }
        let part = self.describe_part();
        self.performance.explore = Some(part);
        self.performance.base = self.totals();
        let equity = self.performance.equity;
        self.performance.part = Drawdown { peak: equity, worst: Decimal::ZERO };
    }

    /// Value the position at a trade whose fills are already in the profit.
    pub(super) fn value_at(&mut self, price: Decimal, time: MicroSec) {
        let day = FLOOR_DAY(time);
        if self.performance.day < day {
            self.end_day();
            self.performance.day = day;
        }
        let equity = if self.psudo_position.is_zero() {
            self.total_profit
        } else {
            self.total_profit + (price - self.average_price) * self.psudo_position
        };
        let performance = &mut self.performance;
        if equity != performance.equity {
            performance.equity = equity;
            performance.all.add(equity);
            performance.part.add(equity);
        }
    }

    fn end_day(&mut self) {
        if self.performance.day != 0 {
            let row = (self.performance.day, self.performance.equity, self.psudo_position);
            self.performance.daily.push(row);
        }
    }

    fn describe_performance(&self) -> Value {
        let performance = &self.performance;
        let mut daily = performance.daily.clone();
        if performance.day != 0 {
            daily.push((performance.day, performance.equity, self.psudo_position));
        }
        let daily: Vec<_> = daily.iter()
            .map(|(day, equity, position)| json!([date_string(*day), equity, position])).collect();
        let periods = (performance.evaluate_from != 0).then(|| match &performance.explore {
            Some(explore) => json!({ "explore": explore, "evaluate": self.describe_part() }),
            None => json!({ "explore": self.describe_part(), "evaluate": null }),
        });
        json!({
            "marked_profit": performance.equity,
            "max_drawdown": performance.all.worst,
            "daily": daily,
            "periods": periods,
        })
    }
}

impl Session {
    pub(crate) fn describe_market(&self) -> Value {
        let config = &self.market_config;
        json!({
            "exchange": config.exchange_name,
            "production": self.production,
            "category": config.trade_category,
            "symbol": config.unified_symbol,
            "quote_currency": config.quote_currency,
            "maker_fee": config.maker_fee,
            "taker_fee": config.taker_fee,
            "market_order_price_slip": config.market_order_price_slip,
        })
    }

    pub(crate) fn describe_result(&self) -> Value {
        let mut result = self.describe_performance();
        let own = json!({
            "clock_interval_sec": self.clock_interval_sec,
            "profit": self.profit,
            "total_profit": self.total_profit,
            "position": self.psudo_position,
            "fees_by_currency": self.fees_by_currency,
            "orders": self.limit_buy_count + self.limit_sell_count + self.market_buy_count + self.market_sell_count,
            "fills": self.fill_count,
        });
        if let Value::Object(own) = own {
            for (key, value) in own {
                result[key] = value;
            }
        }
        result
    }
}
