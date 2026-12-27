// Copyright(c) 2026. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

//! Live trades for the multi-market engine, with simulated orders.

use super::*;
use std::collections::BTreeMap;

/// How often streams, Ctrl-C and agent messages are checked, also without trades.
const POLL: Duration = Duration::from_millis(200);
/// How often a run reports its progress, or the markets it still waits for.
const REPORT: Duration = Duration::from_secs(60);

/// Least time to wait for the first trades of a quiet market when `execute_time` is set.
const START_LIMIT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 600 });

/// What the feed of one market delivered during a `dry_run_multi`.
#[derive(Debug, Clone, Default)]
pub(in crate::runner) struct FeedStats {
    trades: i64,
    /// Local receive time minus trade time, in ms, with its number of trades.
    lag_ms: BTreeMap<i64, i64>,
    late_trades: i64,
    outages: i64,
    outage_time: Duration,
    down_since: Option<Instant>,
}

impl FeedStats {
    fn lag(&self, quantile: f64) -> Option<i64> {
        let rank = (self.trades as f64 * quantile).ceil().max(1.0) as i64;
        let mut seen = 0;
        self.lag_ms.iter().find(|(_, count)| {
            seen += **count;
            rank <= seen
        }).map(|(ms, _)| *ms)
    }

    fn set_ready(&mut self, ready: bool) {
        if ready {
            if let Some(since) = self.down_since.take() {
                self.outage_time += since.elapsed();
            }
        } else if self.down_since.is_none() {
            self.outages += 1;
            self.down_since = Some(Instant::now());
        }
    }

    pub(in crate::runner) fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("trades", self.trades)?;
        dict.set_item("lag_ms_p50", self.lag(0.5))?;
        dict.set_item("lag_ms_p99", self.lag(0.99))?;
        dict.set_item("late_trades", self.late_trades)?;
        dict.set_item("outages", self.outages)?;
        let open = self.down_since.map_or(Duration::ZERO, |since| since.elapsed());
        dict.set_item("outage_sec", (self.outage_time + open).as_secs_f64())?;
        Ok(dict)
    }

    fn line(&self, name: &str) -> String {
        let ms = |quantile| self.lag(quantile).map_or("-".into(), |ms| ms.to_string());
        let down = if self.down_since.is_some() { "  DISCONNECTED" } else { "" };
        let open = self.down_since.map_or(Duration::ZERO, |since| since.elapsed());
        format!("{name}: {} trades, lag {} ms (p99 {}), {} late, {} outages ({:.0} sec){down}",
            self.trades, ms(0.5), ms(0.99), self.late_trades, self.outages,
            (self.outage_time + open).as_secs_f64())
    }
}

/// Turns Ctrl-C into KeyboardInterrupt during the run. `import rbot` installs a handler that
/// exits the process, which would lose the result. Any other handler is left alone.
struct CtrlC<'py>(Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>);

impl<'py> CtrlC<'py> {
    fn catch(py: Python<'py>) -> Self {
        let swap = || -> PyResult<Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>> {
            let signal = py.import("signal")?.into_any();
            let old = signal.call_method1("getsignal", (signal.getattr("SIGINT")?,))?;
            if !old.is(&py.import("rbot")?.getattr("terminate")?) {
                return Ok(None);
            }
            // Python allows this in the main thread only.
            signal.call_method1("signal",
                (signal.getattr("SIGINT")?, signal.getattr("default_int_handler")?))?;
            Ok(Some((signal, old)))
        };
        Self(swap().unwrap_or(None))
    }
}

impl Drop for CtrlC<'_> {
    fn drop(&mut self) {
        if let Some((signal, old)) = &self.0 {
            let restore = || signal.call_method1("signal", (signal.getattr("SIGINT")?, old));
            if let Err(e) = restore() {
                log::error!("could not restore the SIGINT handler: {e}");
            }
        }
    }
}

/// A missing attribute means that the market does not report this state.
fn stream_state(market: &Bound<PyAny>, name: &str) -> PyResult<bool> {
    Ok(!market.hasattr(name)? || market.getattr(name)?.extract()?)
}

impl Runner {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runner) fn run_multi_live(
        &mut self,
        markets: &Bound<PyDict>,
        agent: &Bound<PyAny>,
        execute_time: i64,
        verbose: bool,
        log_memory: bool,
        log_file: Option<String>,
        no_download: bool,
        clock_delay: MicroSec,
        latency: MicroSec,
        simulation: Simulation,
    ) -> anyhow::Result<Py<PyDict>> {
        let py = markets.py();
        self.reset_count();
        self.feed_stats.clear();
        self.execute_time = execute_time;
        self.verbose = verbose;
        self.execute_mode = ExecuteMode::Dry;
        let entries = self.check_multi(markets, agent, no_download, "dry_run_multi")?;

        // The hub knows exchange, category and symbol only.
        let mut keys = Vec::new();
        for (name, _, market) in &entries {
            let config = market.getattr("config")?.extract::<MarketConfig>().map_err(PyErr::from)?;
            let key = (config.exchange_name, config.trade_category, config.trade_symbol);
            if let Some(same) = keys.iter().position(|k| *k == key) {
                anyhow::bail!("markets '{}' and '{name}' are the same market. Production and testnet \
                    of one market cannot run together", entries[same].0);
            }
            keys.push(key);
        }

        // Every market first, so that waiting for one does not leave old trades of another.
        for (_, exchange, market) in &entries {
            self.prepare_data(exchange, market, no_download)?;
        }
        let (sessions, venues) = self.open_venues(py, &entries, log_memory, log_file, &simulation)?;
        let logged = logged(py, &venues);
        let mut stats = vec![FeedStats::default(); venues.len()];
        for ((venue, (name, _, market)), stat) in venues.iter().zip(&entries).zip(&mut stats) {
            // One market can disconnect while the others are prepared, and on_init can order.
            let ready = stream_state(market, "market_stream_ready")?;
            if !ready {
                log::warn!("market data of '{name}' disconnected");
            }
            stat.set_ready(ready);
            let mut session = venue.session.borrow_mut(py);
            session.advance_time(NOW());
            session.set_stream_ready(ready);
        }
        self.begin_record(agent, &logged)?;
        let engine = self.start_engine(agent, &sessions, venues);
        if engine.is_err() {
            self.settle_period();
            self.end_record(py, &logged, &engine);
        }
        let mut engine = engine?;
        let queue = MARKET_HUB.subscribe_markets(keys);

        let started = NOW();
        let ctrl_c = CtrlC::catch(py);
        let mut slow = (0, Duration::ZERO);
        let result = self.live_loop(py, &mut engine, &entries, &queue, &mut stats, clock_delay, latency, &mut slow);
        drop(ctrl_c);
        self.settle_period();
        self.end_record(py, &logged, &result);
        for (venue, stat) in engine.venues.iter().zip(&mut stats) {
            stat.set_ready(true);
            self.feed_stats.insert(venue.name.clone(), stat.clone());
        }
        match result {
            // A forward test is often stopped by hand. Keep its result.
            Err(e) if e.downcast_ref::<PyErr>()
                .is_some_and(|e| e.is_instance_of::<pyo3::exceptions::PyKeyboardInterrupt>(py)) =>
            {
                println!("Stopped by Ctrl-C");
            }
            other => other?,
        }

        for (venue, stat) in engine.venues.iter().zip(&stats) {
            if stat.lag(0.5).is_some_and(|ms| ms < 0) {
                println!("WARNING: trades of '{}' are dated {} ms in the future. The clock of this \
                    computer is probably behind", venue.name, -stat.lag(0.5).unwrap_or_default());
            }
        }
        if 0 < slow.0 {
            println!("WARNING: the agent took longer than order_latency_ms {} times, up to {} ms. \
                Its orders would have been sent later", slow.0, slow.1.as_millis());
        }
        if verbose {
            for line in get_agent_message() {
                println!("{line}");
            }
            for (venue, stat) in engine.venues.iter().zip(&stats) {
                println!("{}", stat.line(&venue.name));
            }
        }
        self.print_run_result(started);
        Ok(sessions.unbind())
    }

    /// The run can end long after the last trade, or before the agent started.
    fn settle_period(&mut self) {
        self.last_timestamp = self.last_timestamp.max(NOW());
        if self.start_timestamp == 0 {
            self.start_timestamp = self.last_timestamp;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn live_loop(
        &mut self,
        py: Python,
        engine: &mut Engine,
        entries: &[Entry],
        queue: &Receiver<(usize, MicroSec, MarketMessage)>,
        stats: &mut [FeedStats],
        clock_delay: MicroSec,
        latency: MicroSec,
        slow: &mut (i64, Duration),
    ) -> anyhow::Result<()> {
        let limit = (0 < self.execute_time).then(|| Duration::from_secs(self.execute_time as u64));
        let mut begin = Instant::now(); // of the warm-up, then of the run
        let mut running = false;
        let mut checked: Option<Instant> = None;
        let mut reported = Instant::now();
        let mut now = NOW();
        let mut last_clock = 0; // last one the agent saw
        loop {
            py.check_signals()?;
            if checked.is_none_or(|at| POLL <= at.elapsed()) {
                checked = Some(Instant::now());
                for (i, (name, _, market)) in entries.iter().enumerate() {
                    anyhow::ensure!(stream_state(market, "market_stream_alive")?,
                        "stream of '{name}' ended and will not reconnect");
                    let ready = stream_state(market, "market_stream_ready")?;
                    if ready != stats[i].down_since.is_none() {
                        log::warn!("market data of '{name}' {}", if ready { "is back" } else { "disconnected" });
                        stats[i].set_ready(ready);
                        engine.venues[i].session.borrow_mut(py).set_stream_ready(ready);
                    }
                    // A quiet market can have trades of one side only for many minutes.
                    if engine.warming_up && ready && market.hasattr("board_ready")?
                        && market.getattr("board_ready")?.extract()?
                    {
                        match market.getattr("edge_price").and_then(|edges| edges.extract::<(Decimal, Decimal)>()) {
                            Ok((bid, ask)) => engine.venues[i].session.borrow_mut(py).set_first_edges(bid, ask),
                            Err(e) => log::warn!("no best prices of '{name}' yet: {e}"),
                        }
                    }
                }
                if engine.warming_up {
                    self.multi_try_start(py, engine)?;
                }
                if self.verbose {
                    for line in get_agent_message() {
                        println!("{line}");
                    }
                }
                if REPORT <= reported.elapsed() {
                    reported = Instant::now();
                    if engine.warming_up {
                        println!("waiting for trades of {}", engine.waiting_markets(py));
                    } else if self.verbose {
                        let lines: Vec<_> = engine.venues.iter().zip(stats.iter())
                            .map(|(venue, stat)| stat.line(&venue.name)).collect();
                        println!("[{}] {}", time_string(NOW()), lines.join(" | "));
                    }
                    flush_log();
                }
            }
            if !running && !engine.warming_up {
                running = true;
                begin = Instant::now();
                now = now.max(NOW());
                self.start_timestamp = now;
                if engine.interval != 0 {
                    self.current_clock = FLOOR_SEC(now, engine.interval);
                }
            }
            let limit = limit.map(|limit| if engine.warming_up { limit.max(START_LIMIT) } else { limit });
            if limit.is_some_and(|limit| limit <= begin.elapsed()) {
                anyhow::ensure!(!engine.warming_up,
                    "not enough trades within {} sec to start: {}",
                    begin.elapsed().as_secs(), engine.waiting_markets(py));
                return Ok(());
            }

            let message = queue.try_recv().ok().or_else(|| {
                let mut wait = POLL;
                if !engine.warming_up && engine.interval != 0 {
                    let due = self.current_clock + SEC(engine.interval) + clock_delay;
                    wait = wait.min(Duration::from_micros((due - NOW()).max(0) as u64));
                }
                if let Some(limit) = limit {
                    wait = wait.min(limit.saturating_sub(begin.elapsed()));
                }
                // Let other Python threads run while nothing happens.
                py.detach(|| queue.recv_timeout(wait).ok())
            });
            now = now.max(NOW());
            let trade = match message {
                Some((index, received, MarketMessage::Trade(trade))) => {
                    // Never behind the exchange, or an order could fill at an earlier trade.
                    now = now.max(trade.time);
                    let stat = &mut stats[index];
                    stat.trades += 1;
                    *stat.lag_ms.entry((received - trade.time).div_euclid(1000)).or_default() += 1;
                    if trade.time < last_clock {
                        stat.late_trades += 1;
                    }
                    Some((index, received, trade))
                }
                Some(_) => continue,
                None => None,
            };

            let work = Instant::now();
            if !engine.warming_up && engine.interval != 0 {
                // A clock waits for the trades before it: until every market has a trade after
                // it, or until everything received within clock_delay was handled.
                let waited = trade.as_ref().map_or(now, |(_, received, _)| *received) - clock_delay;
                let reached = engine.venues.iter().enumerate().map(|(i, venue)| match &trade {
                    Some((index, _, trade)) if *index == i => trade.time,
                    _ => venue.session.borrow(py).get_last_trade_time(),
                }).min().unwrap_or(0);
                let clock = FLOOR_SEC(waited.max(reached), engine.interval);
                if self.current_clock < clock {
                    self.multi_clock(py, engine, clock, Some(now))?;
                    last_clock = clock;
                }
            }
            if let Some((index, _, trade)) = trade {
                self.multi_trade(py, engine, index, &trade, now)?;
            }
            let took = work.elapsed();
            if 0 < latency && Duration::from_micros(latency as u64) < took {
                slow.0 += 1;
                slow.1 = slow.1.max(took);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::{IntoPyDict, PyModule};
    use rbot_lib::common::LogStatus;
    use rbot_lib::net::BroadcastMessage;
    use rust_decimal_macros::dec;
    use crate::runner::one_at_a_time;
    use std::thread::sleep;

    /// Two markets without a network. `tag` keeps tests that run in parallel apart.
    fn setup<'py>(py: Python<'py>, tag: &str, agent: &str) -> (Bound<'py, PyDict>, Bound<'py, PyAny>) {
        // Python returns the same module for the same name.
        let module = |name: &str| std::ffi::CString::new(format!("live_{tag}_{name}")).unwrap();
        let markets = PyDict::new(py);
        for name in ["a", "b"] {
            let market = PyModule::from_code(py, c"
production = False
market_stream_ready = market_stream_alive = True
def open_market_stream(): pass
", c"market.py", &module(name)).unwrap();
            let config = MarketConfig { trade_symbol: format!("{tag}-{name}"), ..Default::default() };
            market.setattr("config", config).unwrap();
            markets.set_item(name, (&market, &market)).unwrap();
        }
        let code = std::ffi::CString::new(format!("
import time, _thread
class Agent:
    def __init__(self): self.log = []
{agent}
agent = Agent()")).unwrap();
        let agent = PyModule::from_code(py, &code, c"agent.py", &module("agent")).unwrap();
        (markets, agent.getattr("agent").unwrap())
    }

    fn send(tag: &str, name: &str, time: MicroSec, side: OrderSide, size: Decimal) {
        let config = MarketConfig::default();
        MARKET_HUB.publish(BroadcastMessage {
            exchange: config.exchange_name,
            category: config.trade_category,
            symbol: format!("{tag}-{name}"),
            msg: MarketMessage::Trade(Trade::new(time, side, dec!(100), size, LogStatus::UnFix, "1")),
        }).unwrap();
    }

    fn run(markets: &Bound<PyDict>, agent: &Bound<PyAny>, sec: i64, latency: i64, delay: i64)
        -> (Runner, anyhow::Result<Py<PyDict>>)
    {
        let mut runner = Runner::new();
        let result = runner.dry_run_multi(markets, agent, sec, latency, true, 0.0, delay, true, false, true, None, false, None);
        (runner, result)
    }

    fn log(agent: &Bound<PyAny>) -> Vec<String> {
        agent.getattr("log").unwrap().extract().unwrap()
    }

    fn stat(py: Python, runner: &Runner, name: &str, key: &str) -> f64 {
        runner.get_feed_stats(py).unwrap().get_item(name).unwrap().unwrap()
            .get_item(key).unwrap().extract().unwrap()
    }

    /// Sends in the background, while the run waits.
    fn feed(work: impl FnOnce() + Send + 'static) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            sleep(Duration::from_millis(300)); // the run subscribes first
            work()
        })
    }

    use OrderSide::{Buy, Sell};

    #[test]
    fn orders_fill_at_trades_after_their_arrival() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "FILL", "
    def on_tick(self, sessions, name, side, price, size):
        s = sessions[name]
        self.log.append(f'tick {name} {size} {s.execute_mode} {s.stream_ready}')
        if name == 'a' and size == 2:
            assert sessions['a'].timestamp == sessions['b'].timestamp >= s.last_trade_time
            s.market_order('Buy', 3)
    def on_update(self, sessions, name, order):
        self.log.append(f'{name} {order.status} {order.execute_size:.0f}')
");
            let sender = feed(|| {
                send("FILL", "a", NOW(), Sell, dec!(1));
                send("FILL", "b", NOW(), Sell, dec!(1)); // both are known now
                let first = NOW();
                send("FILL", "a", first, Buy, dec!(2));
                sleep(Duration::from_millis(500));
                send("FILL", "a", first + 50_000, Buy, dec!(4)); // received late, traded before arrival
                send("FILL", "b", NOW(), Buy, dec!(5)); // another market
                send("FILL", "a", NOW(), Buy, dec!(6));
            });
            let (runner, result) = run(&markets, &agent, 1, 300, 0);
            sender.join().unwrap();
            let sessions = result.unwrap();
            assert_eq!(log(&agent), ["tick a 2.0 Dry True", "tick a 4.0 Dry True", "tick b 5.0 Dry True",
                "tick a 6.0 Dry True", "a Filled 3"]);
            let a = sessions.bind(py).get_item("a").unwrap().unwrap();
            assert_eq!(a.getattr("position").unwrap().extract::<f64>().unwrap(), 3.0);
            assert_eq!((stat(py, &runner, "a", "trades"), stat(py, &runner, "b", "trades")), (4.0, 2.0));
        });
    }

    #[test]
    fn the_clock_runs_without_trades_and_waits_for_late_ones() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "CLOCK", "
    def on_init(self, sessions):
        for s in sessions.values(): s.clock_interval_sec = 1
    def on_clock(self, sessions, clock):
        for s in sessions.values(): assert s.timestamp == clock
        self.log.append(f'{clock} {time.time() - clock / 1e6 >= 0.4}')
    def on_tick(self, sessions, name, side, price, size):
        self.log.append('tick')
");
            let sender = feed(|| {
                send("CLOCK", "a", NOW(), Sell, dec!(1));
                send("CLOCK", "b", NOW(), Sell, dec!(1));
                // The next clock is called within 1.4 s. This trade is dated before it.
                sleep(Duration::from_millis(1700));
                send("CLOCK", "a", NOW() - SEC(2), Sell, dec!(1));
            });
            let (runner, result) = run(&markets, &agent, 4, 0, 400);
            sender.join().unwrap();
            result.unwrap();
            let log = log(&agent);
            let clocks: Vec<_> = log.iter().filter(|line| *line != "tick").collect();
            assert!((3..=4).contains(&clocks.len()), "{log:?}");
            assert!(clocks.iter().all(|line| line.ends_with("True")), "{log:?}");
            let times: Vec<i64> = clocks.iter().map(|l| l.split(' ').next().unwrap().parse().unwrap()).collect();
            assert!(times.windows(2).all(|t| t[1] - t[0] == SEC(1)), "{log:?}");
            assert_eq!(stat(py, &runner, "a", "late_trades"), 1.0);
            assert_eq!(stat(py, &runner, "b", "late_trades"), 0.0);
        });
    }

    #[test]
    fn a_trade_of_every_market_after_the_clock_ends_the_wait() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "EARLY", "
    def on_init(self, sessions):
        for s in sessions.values(): s.clock_interval_sec = 1
    def on_clock(self, sessions, clock):
        self.log.append('clock')
    def on_tick(self, sessions, name, side, price, size):
        self.log.append(name)
");
            let sender = feed(|| {
                send("EARLY", "a", NOW(), Sell, dec!(1));
                send("EARLY", "b", NOW(), Sell, dec!(1));
                sleep(Duration::from_millis(1100));
                send("EARLY", "a", NOW(), Sell, dec!(1));
                send("EARLY", "b", NOW(), Sell, dec!(1));
            });
            let (_, result) = run(&markets, &agent, 2, 0, 60_000);
            sender.join().unwrap();
            result.unwrap();
            // As in a back test, the clock comes before the trade that shows it has passed.
            assert_eq!(log(&agent), ["a", "clock", "b"]);
        });
    }

    #[test]
    fn a_disconnected_market_refuses_orders_and_the_clock_goes_on() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "DOWN", "
    def on_init(self, sessions):
        for s in sessions.values(): s.clock_interval_sec = 1
    def on_clock(self, sessions, clock):
        for name, s in sessions.items():
            try: s.market_order('Buy', 1); result = 'sent'
            except ValueError: result = 'refused'
            self.log.append(f'{name} {s.stream_ready} {result}')
        self.market.market_stream_ready = True
");
            let market = markets.get_item("b").unwrap().unwrap().get_item(1).unwrap();
            agent.setattr("market", &market).unwrap();
            market.setattr("market_stream_ready", false).unwrap();
            let sender = feed(|| {
                send("DOWN", "a", NOW(), Sell, dec!(1));
                send("DOWN", "b", NOW(), Sell, dec!(1));
            });
            let (runner, result) = run(&markets, &agent, 3, 0, 0);
            sender.join().unwrap();
            result.unwrap();
            let log = log(&agent);
            assert_eq!(log[..4], ["a True sent", "b False refused", "a True sent", "b True sent"]);
            assert_eq!(stat(py, &runner, "b", "outages"), 1.0);
            assert!((0.2..3.0).contains(&stat(py, &runner, "b", "outage_sec")));
            assert_eq!(stat(py, &runner, "a", "outages"), 0.0);
        });
    }

    #[test]
    fn ctrl_c_keeps_the_result_and_errors_do_not() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            for (action, error) in [("raise KeyboardInterrupt", None), ("raise OSError('agent')", Some("agent")),
                ("self.market.market_stream_alive = False", Some("stream of 'b' ended"))]
            {
                let (markets, agent) = setup(py, "STOP", &format!("
    def on_tick(self, *args):
        self.log.append('tick')
        {action}
"));
                agent.setattr("market", markets.get_item("b").unwrap().unwrap().get_item(1).unwrap()).unwrap();
                let sender = feed(|| {
                    for name in ["a", "b", "a"] {
                        send("STOP", name, NOW(), Sell, dec!(1));
                    }
                });
                let started = Instant::now();
                let (runner, result) = run(&markets, &agent, 20, 0, 0);
                sender.join().unwrap();
                assert!(started.elapsed() < Duration::from_secs(5));
                assert_eq!(log(&agent), ["tick"]);
                assert_eq!(stat(py, &runner, "a", "trades"), 2.0);
                match error {
                    None => assert_eq!(result.unwrap().bind(py).len(), 2),
                    Some(text) => assert!(result.unwrap_err().to_string().contains(text)),
                }
            }
        });
    }

    #[test]
    fn ctrl_c_keeps_position_and_account_together() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let mut accounts = Vec::new();
            for (tick, update) in [("pass", "pass"), ("raise KeyboardInterrupt", "pass"),
                ("pass", "raise KeyboardInterrupt")]
            {
                let (markets, agent) = setup(py, "ACCOUNT", &format!("
    def on_tick(self, sessions, name, side, price, size):
        if size == 2:
            for _ in range(2): sessions[name].market_order('Buy', 1)
        if size == 6: {tick}
    def on_update(self, sessions, name, order): {update}
    def on_account_update(self, sessions, name, account): pass
"));
                let sender = feed(|| {
                    for (name, size) in [("a", dec!(1)), ("b", dec!(1)), ("a", dec!(2))] {
                        send("ACCOUNT", name, NOW(), Sell, size);
                    }
                    sleep(Duration::from_millis(200)); // the orders arrive first
                    send("ACCOUNT", "a", NOW(), Buy, dec!(6));
                });
                let (_, result) = run(&markets, &agent, 1, 0, 0);
                sender.join().unwrap();
                let a = result.unwrap().bind(py).get_item("a").unwrap().unwrap();
                let status = a.getattr("run_info").unwrap().get_item("result").unwrap().get_item("status").unwrap();
                let stopped = tick != "pass" || update != "pass";
                assert_eq!(status.extract::<String>().unwrap(), if stopped { "interrupted" } else { "completed" });
                accounts.push((a.getattr("position").unwrap().extract::<f64>().unwrap(),
                    a.getattr("psudo_account").unwrap().repr().unwrap().to_string()));
            }
            assert_eq!(accounts[0].0, 2.0);
            assert_eq!(accounts[1], accounts[0]);
            assert_eq!(accounts[2], accounts[0]);
        });
    }

    #[test]
    fn on_init_sees_a_market_that_disconnected_during_the_preparation() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "INIT", "
    def on_init(self, sessions):
        for name, s in sessions.items():
            try: s.limit_order('Buy', 100, 1); result = 'sent'
            except ValueError: result = 'refused'
            self.log.append(f'{name} {s.stream_ready} {result}')
    def on_tick(self, *args): pass
");
            markets.get_item("b").unwrap().unwrap().get_item(1).unwrap()
                .setattr("market_stream_ready", false).unwrap();
            let sender = feed(|| {
                send("INIT", "a", NOW(), Sell, dec!(1));
                send("INIT", "b", NOW(), Sell, dec!(1));
            });
            let (runner, result) = run(&markets, &agent, 1, 0, 0);
            sender.join().unwrap();
            result.unwrap();
            assert_eq!(log(&agent), ["a True sent", "b False refused"]);
            assert_eq!((stat(py, &runner, "a", "outages"), stat(py, &runner, "b", "outages")), (0.0, 1.0));
        });
    }

    #[test]
    fn the_reported_period_does_not_need_trades() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            for stopped in [false, true] {
                let (markets, agent) = setup(py, "EMPTY", "
    def on_tick(self, *args): pass
");
                for name in ["a", "b"] {
                    let market = markets.get_item(name).unwrap().unwrap().get_item(1).unwrap();
                    if stopped {
                        // Ctrl-C while the run waits for the first trades.
                        py.run(c"
def stop(name):
    if name == 'market_stream_alive': raise KeyboardInterrupt
    raise AttributeError(name)
del market.market_stream_alive
market.__getattr__ = stop", Some(&[("market", &market)].into_py_dict(py).unwrap()), None).unwrap();
                    } else {
                        market.setattr("board_ready", true).unwrap();
                        market.setattr("edge_price", (dec!(98), dec!(102))).unwrap();
                    }
                }
                let before = NOW();
                let (runner, result) = run(&markets, &agent, 1, 0, 0);
                let sessions = result.unwrap();
                let session = sessions.bind(py).get_item("a").unwrap().unwrap();
                let info = session.getattr("run_info").unwrap().get_item("result").unwrap();
                let time = |key| info.get_item(key).unwrap().extract::<MicroSec>().unwrap();
                assert_eq!((time("first_time"), time("last_time")), (runner.start_timestamp, runner.last_timestamp));
                assert_eq!(runner.loop_count, 0);
                assert!(before <= runner.start_timestamp && runner.last_timestamp <= NOW());
                assert_eq!((runner.last_timestamp - runner.start_timestamp) / SEC(1), i64::from(!stopped));
            }
        });
    }

    #[test]
    fn a_quiet_market_starts_from_its_order_book() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "BOOK", "
    def on_tick(self, sessions, name, side, price, size):
        self.log.append(f'{name} {sessions[\"a\"].last_price} {sessions[\"b\"].last_price}')
");
            let market = markets.get_item("b").unwrap().unwrap().get_item(1).unwrap();
            market.setattr("board_ready", true).unwrap();
            market.setattr("edge_price", (dec!(98), dec!(102))).unwrap();
            let sender = feed(|| {
                send("BOOK", "b", NOW(), Buy, dec!(1)); // before the start of `a`
                send("BOOK", "a", NOW(), Sell, dec!(1));
                send("BOOK", "a", NOW(), Sell, dec!(1));
            });
            let (_, result) = run(&markets, &agent, 1, 0, 0);
            sender.join().unwrap();
            result.unwrap();
            let log = log(&agent);
            assert_eq!(log.len(), 1, "{log:?}");
            assert!(log[0].starts_with("a (100.0, ") && log[0].ends_with(" (98.0, 100.0)"), "{log:?}");
        });
    }

    #[test]
    fn unusable_requests_fail_with_a_reason() {
        let _alone = one_at_a_time();
        Python::initialize();
        Python::attach(|py| {
            let (markets, agent) = setup(py, "BAD", "
    def on_tick(self, sessions, name, side, price, size): pass
");
            let error = |markets: &Bound<PyDict>, agent: &Bound<PyAny>, delay| {
                run(markets, agent, 1, 0, delay).1.unwrap_err().to_string()
            };
            assert!(error(&markets, &agent, -1).contains("clock_delay_ms"));
            // Only one side has traded, so there is no bid for `b`.
            let sender = feed(|| send("BAD", "a", NOW(), Sell, dec!(1)));
            assert!(error(&markets, &agent, 0).ends_with("to start: b"));
            sender.join().unwrap();
            let same = markets.copy().unwrap();
            same.set_item("c", markets.get_item("a").unwrap().unwrap()).unwrap();
            assert!(error(&same, &agent, 0).contains("'a' and 'c' are the same market"));
            let (_, single) = setup(py, "BAD", "
    def on_tick(self, session, side, price, size): pass
");
            assert!(error(&markets, &single, 0).contains("dry_run_multi calls on_tick(sessions, name"));
        });
    }

    #[test]
    fn lag_quantiles() {
        let mut stats = FeedStats::default();
        assert_eq!(stats.lag(0.5), None);
        for ms in 1..=100 {
            stats.trades += 1;
            *stats.lag_ms.entry(ms).or_default() += 1;
        }
        assert_eq!((stats.lag(0.5), stats.lag(0.99)), (Some(50), Some(99)));
    }
}
