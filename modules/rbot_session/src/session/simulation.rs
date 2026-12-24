// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! Optional fill model used by `Runner.back_test_multi`.
//!
//! A `Session` without a `Simulation` keeps the original behaviour: a market order
//! fills in full at the last seen price, and every order is confirmed on the next trade.

use super::*;

#[derive(Debug, Clone)]
pub struct Simulation {
    /// Time an order or a cancel needs to reach the exchange.
    latency: MicroSec,
    /// Fill market orders only up to the size of the trades printed after arrival.
    cap_to_trade_volume: bool,
    /// Refuse new orders when the last trade is older than this. 0 disables the check.
    max_price_age: MicroSec,
    /// Requests on their way to the exchange, with their arrival time.
    in_flight: VecDeque<(MicroSec, Order)>,
    /// Market orders that arrived and still wait for trades.
    working: VecDeque<Order>,
}

impl Simulation {
    pub fn new(latency: MicroSec, cap_to_trade_volume: bool, max_price_age: MicroSec) -> Self {
        Self {
            latency,
            cap_to_trade_volume,
            max_price_age,
            in_flight: VecDeque::new(),
            working: VecDeque::new(),
        }
    }

    /// With no latency and no cap the original order queue is used as is.
    fn delays_fills(&self) -> bool {
        0 < self.latency || self.cap_to_trade_volume
    }

    pub(super) fn waiting(&self) -> impl Iterator<Item = &Order> {
        self.working.iter().chain(self.in_flight.iter().map(|(_, order)| order))
    }
}

impl Session {
    pub(crate) fn set_simulation(&mut self, simulation: Simulation) {
        self.simulation = Some(simulation);
    }

    /// Move the clock without a trade of this market, e.g. when another market traded.
    pub(crate) fn advance_time(&mut self, now: MicroSec) {
        self.current_timestamp = self.current_timestamp.max(now);
    }

    pub(super) fn delays_fills(&self) -> bool {
        self.simulation.as_ref().is_some_and(Simulation::delays_fills)
    }

    pub(super) fn check_price_age(&self) -> PyResult<()> {
        let limit = self.simulation.as_ref().map_or(0, |s| s.max_price_age);
        let age = self.calc_log_timestamp() - self.last_trade_time;
        if 0 < limit && limit < age {
            return Err(rbot_lib::common::OrderValidationError::new_err(format!(
                "stale price: last {} trade is {:.3} sec old (max_price_age_sec={:.3})",
                self.market_config.unified_symbol, age as f64 / 1e6, limit as f64 / 1e6,
            )));
        }
        Ok(())
    }

    pub(super) fn send_simulated(&mut self, order: Order) {
        let now = self.calc_log_timestamp();
        if let Some(sim) = self.simulation.as_mut() {
            sim.in_flight.push_back((now + sim.latency, order));
        }
    }

    /// Orders reach the exchange, then this trade fills them.
    ///
    /// A market order takes only trades of its own side: a Buy print shows a price and
    /// a size that really were on offer to a buyer. It pays `market_order_price_slip` on top.
    pub(super) fn execute_simulated_tick(&mut self, tick: &Trade) -> Vec<Order> {
        let Some(mut sim) = self.simulation.take() else { return vec![] };
        let mut events = Vec::new();

        while sim.in_flight.front().is_some_and(|(arrival, _)| *arrival <= tick.time) {
            let Some((_, order)) = sim.in_flight.pop_front() else { break };
            if order.status == OrderStatus::Canceled {
                let id = &order.order_id;
                let list = if order.order_side == OrderSide::Buy {
                    &mut self.buy_orders
                } else {
                    &mut self.sell_orders
                };
                // It rests in the book, waits as a market order, or arrived just now. None of
                // these if it was filled or canceled while this cancel was on its way.
                let open = list.remove(id)
                    .or_else(|| {
                        let index = sim.working.iter().position(|o| o.order_id == *id)?;
                        sim.working.remove(index)
                    })
                    .or_else(|| {
                        let last = events.iter().rev().find(|o: &&Order| o.order_id == *id)?;
                        (last.status == OrderStatus::New).then(|| last.clone())
                    });
                if let Some(mut open) = open {
                    open.status = OrderStatus::Canceled;
                    events.push(open);
                }
            } else if order.order_type == OrderType::Market {
                sim.working.push_back(order);
            } else {
                events.push(order);
            }
        }

        let mut available = tick.size;
        let slip = self.market_config.market_order_price_slip;
        let mut waiting = VecDeque::new();
        for mut order in std::mem::take(&mut sim.working) {
            let size = if order.order_side != tick.order_side {
                Decimal::ZERO
            } else if sim.cap_to_trade_volume {
                order.remain_size.min(available)
            } else {
                order.remain_size
            };
            if size <= Decimal::ZERO {
                waiting.push_back(order);
                continue;
            }
            // Without the cap a market order may take more than the print. Resting orders
            // still get only what is left.
            available = (available - size).max(Decimal::ZERO);
            order.remain_size -= size;
            order.execute_size = size;
            order.execute_price = if order.order_side == OrderSide::Buy {
                tick.price + slip
            } else {
                tick.price - slip
            };
            order.quote_vol = order.execute_price * size;
            order.status = if order.remain_size.is_zero() {
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            };
            events.push(order.clone());
            if order.status == OrderStatus::PartiallyFilled {
                waiting.push_back(order);
            }
        }
        sim.working = waiting;
        self.simulation = Some(sim);

        // The same print cannot fill our market order and a resting order twice.
        let mut rest = tick.clone();
        rest.size = available;
        events.extend(match tick.order_side {
            OrderSide::Buy => self.sell_orders.consume_trade(&rest),
            OrderSide::Sell => self.buy_orders.consume_trade(&rest),
            _ => vec![],
        });

        self.update_dummy_orders(&mut events);
        events
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbot_lib::common::LogStatus;

    fn session(sim: Option<Simulation>) -> Session {
        Python::initialize();
        Python::attach(|py| {
            let mock = PyModule::from_code(py, c"production = False", c"m.py", c"m").unwrap();
            let config = MarketConfig { market_order_price_slip: dec!(1), ..Default::default() };
            mock.add("config", config).unwrap();
            let mut s = Session::new(&mock, &mock, ExecuteMode::BackTest, false, Some("t"), true).unwrap();
            if let Some(sim) = sim {
                s.set_simulation(sim);
            }
            s
        })
    }

    fn tick(s: &mut Session, ms: i64, side: OrderSide, price: Decimal, size: Decimal) -> Vec<Order> {
        s.on_message(&MarketMessage::Trade(Trade::new(
            SEC(100) + ms * 1000, side, price, size, LogStatus::UnFix, "id",
        )))
    }

    use OrderSide::{Buy, Sell};

    #[test]
    fn market_order_waits_for_latency_and_volume() {
        let mut s = session(Some(Simulation::new(100_000, true, 0)));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        let sent = s.market_order("Buy".into(), dec!(3)).unwrap();
        assert_eq!((sent[0].status, sent[0].remain_size), (OrderStatus::New, dec!(3)));
        assert!(tick(&mut s, 99, Buy, dec!(101), dec!(9)).is_empty()); // not there yet
        assert!(tick(&mut s, 100, Sell, dec!(100), dec!(9)).is_empty()); // other side
        let first = tick(&mut s, 110, Buy, dec!(105), dec!(2));
        assert_eq!((first[0].status, first[0].execute_price, first[0].execute_size),
            (OrderStatus::PartiallyFilled, dec!(106), dec!(2)));
        assert_eq!(s.get_dummy_q().len(), 1);
        assert!(s.get_buy_orders().is_empty(), "a market order must never rest in the book");
        let last = tick(&mut s, 120, Buy, dec!(107), dec!(9));
        assert_eq!((last[0].status, last[0].execute_price, last[0].execute_size),
            (OrderStatus::Filled, dec!(108), dec!(1)));
        assert_eq!(s.get_position(), 3.0);
        assert!(s.get_dummy_q().is_empty());
    }

    #[test]
    fn partial_market_sell_never_rests_at_price_zero() {
        let mut s = session(Some(Simulation::new(0, true, 0)));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        s.market_order("Sell".into(), dec!(2)).unwrap();
        assert_eq!(tick(&mut s, 1, Sell, dec!(99), dec!(1)).len(), 1);
        assert!(tick(&mut s, 2, Buy, dec!(100), dec!(9)).is_empty());
        assert_eq!(s.get_position(), -1.0);
    }

    #[test]
    fn one_print_is_not_used_twice() {
        let mut s = session(Some(Simulation::new(0, true, 0)));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        s.limit_order("Sell".into(), dec!(101), dec!(2)).unwrap();
        tick(&mut s, 1, Sell, dec!(99), dec!(1));
        s.market_order("Buy".into(), dec!(2)).unwrap();
        let events = tick(&mut s, 2, Buy, dec!(102), dec!(3));
        let sizes: Vec<_> = events.iter().map(|o| o.execute_size).collect();
        assert_eq!(sizes, [dec!(2), dec!(1)]);
    }

    #[test]
    fn a_fill_can_beat_a_cancel() {
        let mut s = session(Some(Simulation::new(100_000, true, 0)));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        s.limit_order("Buy".into(), dec!(98), dec!(3)).unwrap();
        tick(&mut s, 200, Sell, dec!(99), dec!(1));
        let id = s.get_buy_orders()[0].order_id.clone();
        s.cancel_order(&id).unwrap();
        s.cancel_order(&id).unwrap(); // a repeated cancel is harmless
        assert_eq!(tick(&mut s, 250, Sell, dec!(97), dec!(1))[0].execute_size, dec!(1));
        let done = tick(&mut s, 300, Sell, dec!(97), dec!(9));
        assert_eq!(done.len(), 1);
        assert_eq!((done[0].status, done[0].remain_size), (OrderStatus::Canceled, dec!(2)));
        assert!(s.get_buy_orders().is_empty());
        assert_eq!(s.get_position(), 1.0);
    }

    #[test]
    fn a_print_is_shared_even_without_the_volume_cap() {
        let mut s = session(Some(Simulation::new(100_000, false, 0)));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        s.limit_order("Sell".into(), dec!(101), dec!(2)).unwrap();
        tick(&mut s, 200, Sell, dec!(99), dec!(1));
        s.market_order("Buy".into(), dec!(2)).unwrap();
        s.market_order("Buy".into(), dec!(2)).unwrap();
        let events = tick(&mut s, 400, Buy, dec!(102), dec!(5));
        let sizes: Vec<_> = events.iter().map(|o| o.execute_size).collect();
        assert_eq!(sizes, [dec!(2), dec!(2), dec!(1)]); // both market orders in full, the rest for the limit
        s.market_order("Buy".into(), dec!(9)).unwrap();
        let events = tick(&mut s, 600, Buy, dec!(102), dec!(5));
        assert_eq!(events.len(), 1, "nothing is left for the resting order");
        assert_eq!(events[0].execute_size, dec!(9));
    }

    #[test]
    fn a_cancel_stops_the_rest_of_a_market_order() {
        let mut s = session(Some(Simulation::new(100_000, true, 0)));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        let id = s.market_order("Buy".into(), dec!(3)).unwrap()[0].order_id.clone();
        tick(&mut s, 100, Buy, dec!(100), dec!(1));
        Python::attach(|py| assert!(!s.cancel_order(&id).unwrap().is_none(py)));
        s.cancel_order(&id).unwrap(); // a repeated cancel is harmless
        // Still on its way: a fill can beat the cancel.
        assert_eq!(tick(&mut s, 150, Buy, dec!(100), dec!(1))[0].execute_size, dec!(1));
        let done = tick(&mut s, 200, Buy, dec!(100), dec!(9));
        assert_eq!(done.len(), 1);
        assert_eq!((done[0].status, done[0].remain_size), (OrderStatus::Canceled, dec!(1)));
        assert_eq!((done[0].free_home_change, done[0].lock_home_change), (dec!(0), dec!(0)));
        assert!(tick(&mut s, 300, Buy, dec!(100), dec!(9)).is_empty());
        assert_eq!(s.get_position(), 2.0);
        assert!(s.get_dummy_q().is_empty());
        Python::attach(|py| assert!(s.cancel_order(&id).unwrap().is_none(py)));
    }

    #[test]
    fn an_order_can_be_canceled_before_it_arrives() {
        let mut s = session(Some(Simulation::new(100_000, true, 0)));
        tick(&mut s, 0, Sell, dec!(99), dec!(5));
        tick(&mut s, 0, Buy, dec!(100), dec!(5));
        let market = s.market_order("Buy".into(), dec!(3)).unwrap()[0].order_id.clone();
        let limit = s.limit_order("Sell".into(), dec!(101), dec!(3)).unwrap()[0].order_id.clone();
        for id in [&market, &limit, &limit] {
            s.cancel_order(id).unwrap();
        }
        // Order and cancel arrive before the same trade, which fills neither.
        let events = tick(&mut s, 200, Buy, dec!(105), dec!(9));
        let seen: Vec<_> = events.iter().map(|o| (o.order_id.clone(), o.status)).collect();
        assert_eq!(seen, [(limit.clone(), OrderStatus::New), (market, OrderStatus::Canceled),
            (limit, OrderStatus::Canceled)]);
        let locked: Decimal = events.iter().map(|o| o.lock_foreign_change).sum();
        assert_eq!(locked, dec!(0));
        assert!(tick(&mut s, 300, Buy, dec!(105), dec!(9)).is_empty());
        assert!(s.get_sell_orders().is_empty());
        assert_eq!(s.get_position(), 0.0);
    }

    #[test]
    fn old_prices_are_refused_only_when_asked() {
        for (limit, refused) in [(SEC(1), true), (0, false)] {
            let mut s = session(Some(Simulation::new(0, true, limit)));
            tick(&mut s, 0, Sell, dec!(99), dec!(5));
            tick(&mut s, 0, Buy, dec!(100), dec!(5));
            s.market_order("Buy".into(), dec!(1)).unwrap();
            s.advance_time(SEC(103));
            assert_eq!(s.get_price_age_sec(), 3.0);
            assert_eq!(s.market_order("Buy".into(), dec!(1)).is_err(), refused);
            assert_eq!(s.limit_order("Buy".into(), dec!(98), dec!(1)).is_err(), refused);
        }
    }

    #[test]
    fn disabled_model_matches_the_original() {
        let run = |sim| {
            let mut s = session(sim);
            let mut out = vec![];
            for i in 0..60i64 {
                let side = if i % 3 == 0 { Buy } else { Sell };
                let fills = tick(&mut s, i, side, Decimal::from(100 + i % 7), dec!(2));
                out.extend(fills.into_iter().map(|o| (o.status, o.execute_price, o.execute_size, o.update_time)));
                if i % 5 == 2 { s.market_order("Buy".into(), dec!(3)).unwrap(); }
                if i % 5 == 3 { s.limit_order("Sell".into(), dec!(103), dec!(3)).unwrap(); }
                if i % 11 == 0 {
                    if let Some(o) = s.get_sell_orders().first() { s.cancel_order(&o.order_id).unwrap(); }
                }
            }
            assert!(out.len() > 20);
            (out, s.total_profit, s.get_position())
        };
        assert_eq!(run(None), run(Some(Simulation::new(0, false, 0))));
    }
}
