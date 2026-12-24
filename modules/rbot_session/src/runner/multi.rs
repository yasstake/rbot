// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! Back test of one agent on several markets, replayed in time order.

use super::*;
use crate::Simulation;
use pyo3::types::{PyDict, PyDictMethods, PyTuple};
use rbot_lib::common::{date_string, OrderSide, DAYS, FLOOR_DAY};

const MAX_LISTED_DAYS: usize = 10; // days named in one error message

struct Venue {
    name: String,
    session: Py<Session>,
    config: MarketConfig,
    receiver: Receiver<MarketMessage>,
    /// Next trade, already read. None at the end of the data.
    head: Option<Trade>,
    warmup_steps: i64,
}

impl Venue {
    fn read(&mut self) -> anyhow::Result<()> {
        self.head = match self.receiver.recv() {
            Ok(MarketMessage::Trade(trade)) => Some(trade),
            Ok(MarketMessage::ErrorMessage(e)) => anyhow::bail!("market '{}': {e}", self.name),
            Ok(other) => anyhow::bail!("market '{}': unexpected message {other:?}", self.name),
            Err(_) => None,
        };
        Ok(())
    }
}

/// Callback name and its arguments after `self`.
const CALLBACKS: [(&str, &[&str]); 6] = [
    ("on_init", &["sessions"]),
    ("on_clock", &["sessions", "clock"]),
    ("on_tick", &["sessions", "name", "side", "price", "size"]),
    ("on_update", &["sessions", "name", "order"]),
    ("on_account_update", &["sessions", "name", "account"]),
    // Every trade with its original ID, before any session sees it.
    ("on_backtest_trade", &["name", "trade"]),
];

/// Reject single-market agents before any data is replayed.
fn check_agent(agent: &Bound<PyAny>) -> anyhow::Result<()> {
    let py = agent.py();
    let signature = py.import("inspect")?.getattr("signature")?;
    for (name, args) in CALLBACKS {
        if !has_method(agent, name) {
            continue;
        }
        let expected = format!("back_test_multi calls {name}({})", args.join(", "));
        // Some C callables have no signature. Leave those to the call itself.
        let Ok(sig) = signature.call1((agent.getattr(name)?,)) else { continue };
        anyhow::ensure!(
            sig.call_method1("bind", PyTuple::new(py, args)?).is_ok(),
            "{expected}, but the agent defines {name}{sig}. Agents written for back_test take \
             one session and must be ported"
        );
        // on_init and on_clock have the same number of arguments in both styles.
        let first = sig.getattr("parameters")?.call_method0("keys")?.try_iter()?.next();
        if let Some(first) = first {
            anyhow::ensure!(
                first?.extract::<String>()? != "session",
                "{expected}: the first argument is a dict of sessions. This agent looks written \
                 for back_test. Port it and rename 'session' to 'sessions'"
            );
        }
    }
    Ok(())
}

impl Runner {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_multi(
        &mut self,
        markets: &Bound<PyDict>,
        agent: &Bound<PyAny>,
        start_time: MicroSec,
        end_time: MicroSec,
        execute_time: i64,
        verbose: bool,
        log_memory: bool,
        simulation: Simulation,
    ) -> anyhow::Result<Py<PyDict>> {
        let py = markets.py();
        anyhow::ensure!(!markets.is_empty(), "markets is empty");
        anyhow::ensure!(0 < start_time && start_time < end_time,
            "start_time and end_time are required, and start_time must be earlier");

        self.reset_count();
        self.execute_time = execute_time;
        self.verbose = verbose;
        self.execute_mode = ExecuteMode::BackTest;
        self.update_agent_info(agent)?;
        anyhow::ensure!(CALLBACKS.iter().any(|(name, _)| has_method(agent, name)),
            "agent has none of the callbacks back_test_multi calls");
        check_agent(agent)?;

        let mut entries = Vec::new();
        for (name, pair) in markets.iter() {
            let name: String = name.extract()?;
            let (exchange, market): (Bound<PyAny>, Bound<PyAny>) = pair.extract().map_err(|_| {
                anyhow::anyhow!("markets['{name}'] must be a tuple (exchange, market)")
            })?;
            self.update_market_info(&market)?;
            self.check_requirements(&exchange, agent, false, true)?;
            entries.push((name, exchange, market));
        }

        // A day held by only one market would be replayed as if the other had stopped.
        let mut gaps = Vec::new();
        for (name, _, market) in &entries {
            let held: Vec<MicroSec> =
                market.call_method1("archive_dates", (start_time, end_time - 1))?.extract()?;
            let mut missing = Vec::new();
            let mut day = FLOOR_DAY(start_time);
            while day < end_time {
                if !held.contains(&day) {
                    missing.push(date_string(day));
                }
                day += DAYS(1);
            }
            if !missing.is_empty() {
                let more = if MAX_LISTED_DAYS < missing.len() { ", ..." } else { "" };
                gaps.push(format!("'{name}' lacks {} day(s): {}{more}", missing.len(),
                    missing[..missing.len().min(MAX_LISTED_DAYS)].join(", ")));
            }
        }
        anyhow::ensure!(gaps.is_empty(), "archive is incomplete: {}", gaps.join("; "));

        let sessions = PyDict::new(py);
        let mut venues = Vec::new();
        let agent_id = self.agent_id.clone();
        for (name, exchange, market) in &entries {
            let mut session = Session::new(exchange, market, ExecuteMode::BackTest, false,
                Some(&format!("{agent_id}-{name}")), log_memory)?;
            session.set_simulation(simulation.clone());
            let session = Py::new(py, session)?;
            sessions.set_item(name, &session)?;
            let (_, _, receiver) = Self::open_backtest_receiver(market, start_time, end_time - 1)?;
            let mut venue = Venue {
                name: name.clone(),
                session,
                config: market.getattr("config")?.extract::<MarketConfig>().map_err(PyErr::from)?,
                receiver,
                head: None,
                warmup_steps: 0,
            };
            // The archive is read by whole days.
            venue.read()?;
            while venue.head.as_ref().is_some_and(|trade| trade.time < start_time) {
                venue.read()?;
            }
            venues.push(venue);
        }
        self.backtest_start_time = start_time;
        self.backtest_end_time = end_time;

        // The agent gets its own dict, so changing it cannot affect the result.
        let shared = sessions.copy()?;
        if self.has_on_init {
            agent.call_method1("on_init", (&shared,))?;
        }
        let mut interval = 0;
        for venue in &venues {
            let value = venue.session.borrow(py).get_clock_interval_sec();
            anyhow::ensure!(value == 0 || interval == 0 || value == interval,
                "clock_interval_sec differs between sessions ({interval} and {value}). \
                 on_clock is shared by all markets");
            interval = interval.max(value);
        }

        let observe = has_method(agent, "on_backtest_trade");
        let started = NOW();
        let mut warming_up = true;
        // Fills of on_init orders during the warm-up. The agent hears of them when it ends.
        let mut held: Vec<(usize, Vec<Order>, Option<AccountCoins>)> = Vec::new();
        loop {
            py.check_signals()?;
            // Earliest trade first. Markets listed first win ties.
            let next = venues.iter().enumerate()
                .filter_map(|(i, v)| v.head.as_ref().map(|t| (t.time, i)))
                .min();
            let Some((time, index)) = next.filter(|(time, _)| *time < end_time) else { break };
            let Some(trade) = venues[index].head.take() else { break };
            venues[index].read()?;
            if observe {
                agent.call_method1("on_backtest_trade", (&venues[index].name, trade.clone()))?;
            }

            if warming_up {
                let events = self.update_sessions(py, &venues, index, &trade);
                let venue = &mut venues[index];
                venue.warmup_steps += 1;
                {
                    let mut session = venue.session.borrow_mut(py);
                    if MAX_WARMUP_STEPS <= venue.warmup_steps && !session.is_initialized() {
                        let side = if trade.order_side == OrderSide::Buy { "Sell" } else { "Buy" };
                        anyhow::bail!("market '{}' has no {side} trade in its first {MAX_WARMUP_STEPS} \
                            trades, so its bid and ask are not both known", venue.name);
                    }
                    let mut changed = false;
                    for order in &events {
                        changed |= session.update_psudo_account_by_order(order);
                    }
                    let account = if changed && self.has_account_update {
                        let account = session.get_account();
                        session.log_account(&account.extract_pair(&venue.config))?;
                        Some(account)
                    } else {
                        None
                    };
                    if !events.is_empty() {
                        held.push((index, events, account));
                    }
                }
                warming_up = venues.iter().any(|v| !v.session.borrow(py).is_initialized());
                if !warming_up {
                    for (index, events, account) in held.drain(..) {
                        let name = &venues[index].name;
                        if self.has_on_update {
                            for order in events {
                                agent.call_method1("on_update", (&shared, name, order))?;
                                self.on_update_count += 1;
                            }
                        }
                        if let Some(account) = account {
                            agent.call_method1("on_account_update", (&shared, name, account))?;
                            self.on_account_update_count += 1;
                        }
                    }
                }
                continue;
            }

            // As in back_test, the clock fires before the trade that crossed it is visible.
            if self.has_on_clock && interval != 0 {
                let clock = FLOOR_SEC(time, interval);
                let first = self.current_clock == 0;
                if self.current_clock < clock {
                    self.current_clock = clock;
                    if !first {
                        for venue in &venues {
                            let mut session = venue.session.borrow_mut(py);
                            session.set_current_clock(clock);
                            // Everything before the clock was replayed, so bars may use it.
                            session.advance_time(clock);
                        }
                        agent.call_method1("on_clock", (&shared, clock))?;
                        self.on_clock_count += 1;
                    }
                }
            }

            let events = self.update_sessions(py, &venues, index, &trade);
            let venue = &venues[index];
            if self.has_on_tick {
                let (price, size) = (trade.price.to_f64(), trade.size.to_f64());
                agent.call_method1("on_tick", (&shared, &venue.name, trade.order_side, price, size))?;
                self.on_tick_count += 1;
            }
            let mut account_changed = false;
            for order in &events {
                account_changed |= venue.session.borrow_mut(py).update_psudo_account_by_order(order);
                if self.has_on_update {
                    agent.call_method1("on_update", (&shared, &venue.name, order.clone()))?;
                    self.on_update_count += 1;
                }
            }
            if account_changed && self.has_account_update {
                let account = {
                    let mut session = venue.session.borrow_mut(py);
                    let account = session.get_account();
                    session.log_account(&account.extract_pair(&venue.config))?;
                    account
                };
                agent.call_method1("on_account_update", (&shared, &venue.name, account))?;
                self.on_account_update_count += 1;
            }

            self.loop_count += 1;
            if self.start_timestamp == 0 {
                self.start_timestamp = self.last_timestamp;
            } else if 0 < self.execute_time
                && self.start_timestamp + SEC(self.execute_time) < self.last_timestamp
            {
                break;
            }
        }
        // Otherwise the agent was never called, which looks like "no opportunity".
        if warming_up {
            let idle: Vec<_> = venues.iter()
                .filter(|v| !v.session.borrow(py).is_initialized())
                .map(|v| v.name.as_str()).collect();
            anyhow::bail!("not enough trades in the period to start: {}", idle.join(", "));
        }
        if verbose {
            for line in get_agent_message() {
                println!("{line}");
            }
        }
        self.print_run_result(started);
        Ok(sessions.unbind())
    }

    /// Apply a trade to its own market and move every other clock to the same time.
    fn update_sessions(&mut self, py: Python, venues: &[Venue], index: usize, trade: &Trade) -> Vec<Order> {
        let mut events = Vec::new();
        for (i, venue) in venues.iter().enumerate() {
            let mut session = venue.session.borrow_mut(py);
            if i == index {
                events = session.on_message(&MarketMessage::Trade(trade.clone()));
            } else {
                session.advance_time(trade.time);
            }
        }
        self.last_timestamp = trade.time;
        events
    }
}
