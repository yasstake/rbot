// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! One agent on several markets. `run_multi` replays stored trades in time order, and
//! `live` feeds the same code with live trades. Callbacks and fills are handled here only.

use super::*;
use crate::Simulation;
use pyo3::types::{PyDict, PyDictMethods, PyTuple};
use rbot_lib::common::OrderSide;

mod live;
pub(super) use live::FeedStats;


/// The fill model from the arguments of `back_test_multi` and `dry_run_multi`.
pub(super) fn simulation(latency_ms: i64, cap_to_trade_volume: bool, max_price_age_sec: f64) -> anyhow::Result<Simulation> {
    anyhow::ensure!((0..=3_600_000).contains(&latency_ms),
        "order_latency_ms must be between 0 and 3600000");
    anyhow::ensure!((0.0..=1e9).contains(&max_price_age_sec),
        "max_price_age_sec must be 0 (no limit) or positive");
    Ok(Simulation::new(latency_ms * 1000, cap_to_trade_volume, (max_price_age_sec * 1e6) as MicroSec))
}

/// One log for each market: "run.log" becomes "run-<name>.log".
pub(super) fn log_files(file: &str, names: &[&str]) -> anyhow::Result<Vec<String>> {
    let path = std::path::Path::new(file);
    let stem = path.file_stem().and_then(|stem| stem.to_str())
        .ok_or_else(|| anyhow::anyhow!("log_file {file} has no file name"))?;
    let mut files = Vec::new();
    for name in names {
        // Names are free text, such as "BTC/JPY".
        let name: String = name.chars()
            .map(|c| if c.is_alphanumeric() || "-_.".contains(c) { c } else { '_' }).collect();
        let end = path.extension().and_then(|e| e.to_str()).map_or(String::new(), |e| format!(".{e}"));
        let file = path.with_file_name(format!("{stem}-{name}{end}"));
        // As the logger names it, or "a" and "a.log" would end in one file.
        let file = crate::Logger::log_path(&file.to_string_lossy());
        // Some file systems ignore the case.
        anyhow::ensure!(!files.iter().any(|f: &String| f.to_lowercase() == file.to_lowercase()),
            "two markets would share the log file {file}. Rename one of them");
        files.push(file);
    }
    Ok(files)
}

fn logged(py: Python, venues: &[Venue]) -> record::Sessions {
    venues.iter().map(|v| (v.name.clone(), v.session.clone_ref(py))).collect()
}

struct Venue {
    name: String,
    session: Py<Session>,
    config: MarketConfig,
    warmup_steps: i64,
}

/// Stored trades of one market.
struct Tape {
    receiver: Receiver<MarketMessage>,
    /// Next trade, already read. None at the end of the data.
    head: Option<Trade>,
}

impl Tape {
    fn read(&mut self, name: &str) -> anyhow::Result<()> {
        self.head = match self.receiver.recv() {
            Ok(MarketMessage::Trade(trade)) => Some(trade),
            Ok(MarketMessage::ErrorMessage(e)) => anyhow::bail!("market '{name}': {e}"),
            Ok(other) => anyhow::bail!("market '{name}': unexpected message {other:?}"),
            Err(_) => None,
        };
        Ok(())
    }
}

type Entry<'py> = (String, Bound<'py, PyAny>, Bound<'py, PyAny>);

/// State shared by stored and live runs.
struct Engine<'a, 'py> {
    agent: &'a Bound<'py, PyAny>,
    /// The agent gets its own dict, so changing it cannot affect the result.
    shared: Bound<'py, PyDict>,
    venues: Vec<Venue>,
    /// Seconds between `on_clock` calls. 0 without a clock.
    interval: i64,
    warming_up: bool,
    /// Fills of on_init orders during the warm-up. The agent hears of them when it ends.
    held: Vec<(usize, Vec<Order>, Option<AccountCoins>)>,
}

impl Engine<'_, '_> {
    fn waiting_markets(&self, py: Python) -> String {
        let idle: Vec<_> = self.venues.iter()
            .filter(|v| !v.session.borrow(py).is_initialized())
            .map(|v| v.name.as_str()).collect();
        idle.join(", ")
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
fn check_agent(agent: &Bound<PyAny>, runs: &str) -> anyhow::Result<()> {
    let py = agent.py();
    let signature = py.import("inspect")?.getattr("signature")?;
    for (name, args) in CALLBACKS {
        if !has_method(agent, name) {
            continue;
        }
        let expected = format!("{runs} calls {name}({})", args.join(", "));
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
    /// Check the agent and every market before anything is read or connected.
    fn check_multi<'py>(
        &mut self,
        markets: &Bound<'py, PyDict>,
        agent: &Bound<'py, PyAny>,
        no_download: bool,
        runs: &str,
    ) -> anyhow::Result<Vec<Entry<'py>>> {
        anyhow::ensure!(!markets.is_empty(), "markets is empty");
        self.update_agent_info(agent)?;
        anyhow::ensure!(CALLBACKS.iter().any(|(name, _)| has_method(agent, name)),
            "agent has none of the callbacks {runs} calls");
        check_agent(agent, runs)?;
        let mut entries = Vec::new();
        for (name, pair) in markets.iter() {
            let name: String = name.extract()?;
            let (exchange, market): (Bound<PyAny>, Bound<PyAny>) = pair.extract().map_err(|_| {
                anyhow::anyhow!("markets['{name}'] must be a tuple (exchange, market)")
            })?;
            self.update_market_info(&market)?;
            self.check_requirements(&exchange, agent, false, no_download)?;
            entries.push((name, exchange, market));
        }
        self.record.check_price_slips(&entries.iter().map(|(name, ..)| name.as_str()).collect::<Vec<_>>())?;
        Ok(entries)
    }

    fn open_venues<'py>(
        &self,
        py: Python<'py>,
        entries: &[Entry<'py>],
        log_memory: bool,
        log_file: Option<String>,
        simulation: &Simulation,
    ) -> anyhow::Result<(Bound<'py, PyDict>, Vec<Venue>)> {
        let sessions = PyDict::new(py);
        let mut venues = Vec::new();
        let names: Vec<_> = entries.iter().map(|(name, ..)| name.as_str()).collect();
        let files = log_file.map(|file| log_files(&file, &names)).transpose()?;
        for (name, exchange, market) in entries {
            let mut session = Session::new(exchange, market, self.execute_mode.clone(), false,
                Some(&format!("{}-{name}", self.agent_id)), log_memory)?;
            session.set_simulation(simulation.clone());
            self.record.apply_price_slip(name, &mut session);
            if let Some(file) = files.as_ref().map(|files| &files[venues.len()]) {
                session.open_log(file).map_err(|e| {
                    pyo3::exceptions::PyOSError::new_err(format!("cannot open log_file {file}: {e}"))
                })?;
            }
            let session = Py::new(py, session)?;
            sessions.set_item(name, &session)?;
            venues.push(Venue {
                name: name.clone(),
                session,
                config: market.getattr("config")?.extract::<MarketConfig>().map_err(PyErr::from)?,
                warmup_steps: 0,
            });
        }
        Ok((sessions, venues))
    }

    /// Call `on_init` and read the clock interval it chose.
    fn start_engine<'a, 'py>(
        &self,
        agent: &'a Bound<'py, PyAny>,
        sessions: &Bound<'py, PyDict>,
        venues: Vec<Venue>,
    ) -> anyhow::Result<Engine<'a, 'py>> {
        let shared = sessions.copy()?;
        if self.has_on_init {
            agent.call_method1("on_init", (&shared,))?;
        }
        let mut interval = 0;
        for venue in &venues {
            let value = venue.session.borrow(agent.py()).get_clock_interval_sec();
            anyhow::ensure!(value == 0 || interval == 0 || value == interval,
                "clock_interval_sec differs between sessions ({interval} and {value}). \
                 on_clock is shared by all markets");
            interval = interval.max(value);
        }
        if !self.has_on_clock {
            interval = 0;
        }
        Ok(Engine { agent, shared, venues, interval, warming_up: true, held: Vec::new() })
    }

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
        log_file: Option<String>,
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
        let entries = self.check_multi(markets, agent, true, "back_test_multi")?;

        // A day held by only one market would be replayed as if the other had stopped.
        let mut gaps = Vec::new();
        for (name, _, market) in &entries {
            let missing = missing::missing_days(market, start_time, end_time)?;
            if !missing.is_empty() {
                gaps.push(format!("'{name}' lacks {}. {}", missing::list_days(&missing),
                    missing::how_to_download(market, &missing)?));
            }
        }
        anyhow::ensure!(gaps.is_empty(), "archive is incomplete: {}", gaps.join("; "));

        for (_, _, market) in &entries {
            self.record.add_stored(market, start_time, end_time - 1, vec![]);
        }
        self.check_holdout(py, entries.iter().map(|(_, exchange, market)| (exchange, market)))?;
        let (sessions, venues) = self.open_venues(py, &entries, log_memory, log_file, &simulation)?;
        let logged = logged(py, &venues);
        let mut tapes = Vec::new();
        for (name, _, market) in &entries {
            let (_, _, receiver) = Self::open_backtest_receiver(market, start_time, end_time - 1)?;
            let mut tape = Tape { receiver, head: None };
            // The archive is read by whole days.
            tape.read(name)?;
            while tape.head.as_ref().is_some_and(|trade| trade.time < start_time) {
                tape.read(name)?;
            }
            tapes.push(tape);
        }
        self.backtest_start_time = start_time;
        self.backtest_end_time = end_time;

        self.begin_record(agent, &logged)?;
        let result = (|| -> anyhow::Result<()> {
        let mut engine = self.start_engine(agent, &sessions, venues)?;

        let observe = has_method(agent, "on_backtest_trade");
        let started = NOW();
        loop {
            py.check_signals()?;
            // Earliest trade first. Markets listed first win ties.
            let next = tapes.iter().enumerate()
                .filter_map(|(i, tape)| tape.head.as_ref().map(|t| (t.time, i)))
                .min();
            let Some((time, index)) = next.filter(|(time, _)| *time < end_time) else { break };
            let Some(trade) = tapes[index].head.take() else { break };
            tapes[index].read(&engine.venues[index].name)?;
            if observe {
                self.observe(agent, (&engine.venues[index].name, trade.clone()), time)?;
            }

            // As in back_test, the clock fires before the trade that crossed it is visible.
            if !engine.warming_up && engine.interval != 0 {
                let clock = FLOOR_SEC(time, engine.interval);
                if self.current_clock == 0 {
                    self.current_clock = clock;
                } else if self.current_clock < clock {
                    self.multi_clock(py, &engine, clock, None)?;
                }
            }
            let running = !engine.warming_up;
            self.multi_trade(py, &mut engine, index, &trade, time)?;
            if !running {
                continue;
            }

            if self.start_timestamp == 0 {
                self.start_timestamp = self.last_timestamp;
            } else if 0 < self.execute_time
                && self.start_timestamp + SEC(self.execute_time) < self.last_timestamp
            {
                break;
            }
        }
        // Otherwise the agent was never called, which looks like "no opportunity".
        if engine.warming_up {
            anyhow::bail!("not enough trades in the period to start: {}", engine.waiting_markets(py));
        }
        if verbose {
            for line in get_agent_message() {
                println!("{line}");
            }
        }
        self.print_run_result(started);
        Ok(())
        })();
        self.end_record(py, &logged, &result);
        result?;
        Ok(sessions.unbind())
    }

    /// Call `on_clock`. A live run passes the local time as `now`: the agent sees bars up to the
    /// clock, but its orders leave now.
    fn multi_clock(
        &mut self,
        py: Python,
        engine: &Engine,
        clock: MicroSec,
        now: Option<MicroSec>,
    ) -> anyhow::Result<()> {
        self.multi_settle(py, engine)?;
        self.current_clock = clock;
        for venue in &engine.venues {
            let mut session = venue.session.borrow_mut(py);
            session.set_current_clock(clock);
            // Everything before the clock was replayed, so bars may use it.
            session.advance_time(now.unwrap_or(clock));
            session.set_clock_view(now.map(|_| clock));
        }
        let result = engine.agent.call_method1("on_clock", (&engine.shared, clock));
        for venue in &engine.venues {
            venue.session.borrow_mut(py).set_clock_view(None);
        }
        result?;
        self.on_clock_count += 1;
        self.multi_settle(py, engine)
    }

    /// Apply one trade, processed at `now`, and call the agent.
    fn multi_trade(
        &mut self,
        py: Python,
        engine: &mut Engine,
        index: usize,
        trade: &Trade,
        now: MicroSec,
    ) -> anyhow::Result<()> {
        if !engine.warming_up {
            self.multi_settle(py, engine)?; // sent in the last on_update
        }
        // Every clock moves to the same time, then the trade reaches its own market.
        for venue in &engine.venues {
            venue.session.borrow_mut(py).advance_time(now);
        }
        let (events, failed) = {
            let mut session = engine.venues[index].session.borrow_mut(py);
            let events = session.on_message(&MarketMessage::Trade(trade.clone()));
            let failed = session.take_fill_error()
                .map(|e| rbot_lib::common::OrderValidationError::new_err(format!("market '{}': {e}", engine.venues[index].name)));
            (events, failed)
        };
        self.last_timestamp = now;
        if engine.warming_up {
            if let Some(e) = failed {
                return Err(e.into());
            }
            return self.multi_warm_up(py, engine, index, trade, events);
        }

        match failed {
            Some(e) => {
                self.multi_book(py, &engine.venues[index], &events, false);
                return Err(e.into());
            }
            None => self.multi_tell(py, engine, index, Some(trade), &events, None)?,
        }
        self.multi_settle(py, engine)?;
        self.loop_count += 1;
        Ok(())
    }

    /// Apply the orders without a latency that the agent just sent to any market, and tell it.
    /// Positions and accounts of all markets settle before the first `on_update`. What it sends waits for the next call in
    /// every market, or the order of `markets` would decide what still counts now.
    fn multi_settle(&mut self, py: Python, engine: &Engine) -> anyhow::Result<()> {
        let mut settled = Vec::new();
        for (index, venue) in engine.venues.iter().enumerate() {
            let (events, changed) = venue.session.borrow_mut(py).settle_and_book();
            if !events.is_empty() {
                settled.push((index, events, changed));
            }
        }
        let mut settled = settled.into_iter();
        while let Some((index, events, changed)) = settled.next() {
            if let Err(e) = self.multi_tell(py, engine, index, None, &events, Some(changed)) {
                for (index, _, changed) in settled {
                    self.multi_book(py, &engine.venues[index], &[], changed); // only the log is missing
                }
                return Err(e);
            }
        }
        Ok(())
    }

    /// `booked`: the account has all events already, and whether they changed it.
    fn multi_tell(
        &mut self,
        py: Python,
        engine: &Engine,
        index: usize,
        trade: Option<&Trade>,
        events: &[Order],
        booked: Option<bool>,
    ) -> anyhow::Result<()> {
        let mut settled = if booked.is_some() { events.len() } else { 0 };
        let mut account_changed = booked.unwrap_or(false);
        let called = self.multi_callbacks(py, engine, index, trade, events, &mut settled, &mut account_changed);
        if called.is_err() {
            self.multi_book(py, &engine.venues[index], &events[settled..], account_changed);
        }
        called
    }

    /// After an error: the positions already include every fill. Ctrl-C returns the sessions, so
    /// their accounts must include them too.
    fn multi_book(&self, py: Python, venue: &Venue, events: &[Order], account_changed: bool) {
        venue.session.borrow_mut(py).book_orders(events, account_changed, self.has_account_update);
    }

    /// Tell the agent about a trade, if any, and about order events. `settled` counts the events
    /// that are in the account, and `account_changed` stays true until the change is in the log.
    #[allow(clippy::too_many_arguments)]
    fn multi_callbacks(
        &mut self,
        py: Python,
        engine: &Engine,
        index: usize,
        trade: Option<&Trade>,
        events: &[Order],
        settled: &mut usize,
        account_changed: &mut bool,
    ) -> anyhow::Result<()> {
        let (agent, shared, venue) = (engine.agent, &engine.shared, &engine.venues[index]);
        if let Some(trade) = trade.filter(|_| self.has_on_tick) {
            let (price, size) = (trade.price.to_f64(), trade.size.to_f64());
            agent.call_method1("on_tick", (shared, &venue.name, trade.order_side, price, size))?;
            self.on_tick_count += 1;
        }
        for (i, order) in events.iter().enumerate() {
            if *settled <= i {
                *account_changed |= venue.session.borrow_mut(py).update_psudo_account_by_order(order);
                *settled += 1;
            }
            if self.has_on_update {
                agent.call_method1("on_update", (shared, &venue.name, order.clone()))?;
                self.on_update_count += 1;
            }
        }
        if *account_changed && self.has_account_update {
            let account = {
                let mut session = venue.session.borrow_mut(py);
                let account = session.get_account();
                session.log_account(&account.extract_pair(&venue.config))?;
                account
            };
            *account_changed = false;
            agent.call_method1("on_account_update", (shared, &venue.name, account))?;
            self.on_account_update_count += 1;
        }
        Ok(())
    }

    /// Until the bid and ask of every market are known, the agent is not called.
    fn multi_warm_up(
        &mut self,
        py: Python,
        engine: &mut Engine,
        index: usize,
        trade: &Trade,
        events: Vec<Order>,
    ) -> anyhow::Result<()> {
        let venue = &mut engine.venues[index];
        venue.warmup_steps += 1;
        {
            let mut session = venue.session.borrow_mut(py);
            // Live trades keep coming, so only a back test gives up.
            if self.execute_mode == ExecuteMode::BackTest
                && MAX_WARMUP_STEPS <= venue.warmup_steps && !session.is_initialized()
            {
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
                engine.held.push((index, events, account));
            }
        }
        self.multi_try_start(py, engine)
    }

    /// End the warm-up once the bid and ask of every market are known.
    fn multi_try_start(&mut self, py: Python, engine: &mut Engine) -> anyhow::Result<()> {
        engine.warming_up = engine.venues.iter().any(|v| !v.session.borrow(py).is_initialized());
        if engine.warming_up {
            return Ok(());
        }
        for (index, events, account) in std::mem::take(&mut engine.held) {
            let name = &engine.venues[index].name;
            if self.has_on_update {
                for order in events {
                    engine.agent.call_method1("on_update", (&engine.shared, name, order))?;
                    self.on_update_count += 1;
                }
            }
            if let Some(account) = account {
                engine.agent.call_method1("on_account_update", (&engine.shared, name, account))?;
                self.on_account_update_count += 1;
            }
        }
        Ok(())
    }
}
