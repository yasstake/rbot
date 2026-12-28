// Copyright(c) 2022-2024. yasstake. All rights reserved.

use crossbeam_channel::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};
use pyo3::{
    pyclass, pymethods,
    types::{IntoPyDict, PyAnyMethods},
    Bound, Py, PyAny, PyErr, Python, PyResult,
};
use rust_decimal::{prelude::ToPrimitive, Decimal};

use super::{has_method, ExecuteMode, Session};

use rbot_lib::{
    common::{
        calc_class, date_time_string, FeedState, flush_log, format_number, get_agent_message, microsec_to_sec,
         time_string, AccountCoins, MarketConfig, MarketMessage, MarketStream, MicroSec, Order, PyRunningBar, 
         Trade, FLOOR_SEC, MARKET_HUB, MICRO_SECOND, NOW, SEC
    },
    net::{BroadcastMessage, ProxyStatus, UdpReceiver, UdpSender},
};

use rbot_server::{BoardServer, BOARD_ADDRESS};

mod missing;
mod multi;
mod proxy_watch;
mod record;
pub use record::{describe_agent, mask_secrets};

/// Live runs in tests depend on time, and `run` keeps the GIL while it waits. Any other test can hold the
/// GIL too, for a second on a slow disk. So runs the test that calls this in a process of its own, one at a time.
#[cfg(test)]
macro_rules! in_own_process {
    () => {
        if !$crate::runner::is_own_process(std::any::type_name_of_val(&|| ())) {
            return;
        }
    };
}
#[cfg(test)]
use in_own_process;

/// Whether this process runs only the test with this closure. Otherwise starts it and waits for its result.
#[cfg(test)]
fn is_own_process(closure: &str) -> bool {
    const ALONE: &str = "RBOT_TEST_ALONE";
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    if std::env::var_os(ALONE).is_some() {
        return true;
    }
    let _alone = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let name = closure.split_once("::").unwrap().1.trim_end_matches("::{{closure}}");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"]).env(ALONE, "1").output().unwrap();
    let text = String::from_utf8_lossy(&child.stdout);
    assert!(child.status.success() && text.contains("1 passed"),
        "{name} failed in its own process\n{text}\n{}", String::from_utf8_lossy(&child.stderr));
    false
}

/// Runs a strategy (an agent) on stored trades or on a live market.
///
/// - `back_test`: one market, stored trades
/// - `back_test_multi`: several markets or exchanges at once, stored trades (arbitrage)
/// - `dry_run`: one market, live data, simulated orders
/// - `dry_run_multi`: several markets or exchanges at once, live data, simulated orders
/// - `real_run`: one market, live data, real orders
///
/// An agent is any object with some of the callbacks `on_init`, `on_clock`, `on_tick`,
/// `on_update` and `on_account_update`. The same agent works in `back_test`, `dry_run`
/// and `real_run`. `back_test_multi` passes different arguments, and its agents work unchanged
/// in `dry_run_multi`. There is no real run on several markets.
#[pyclass(from_py_object)]
#[derive(Debug, Clone)]
pub struct Runner {
    has_on_init: bool,
    has_on_clock: bool,
    has_on_tick: bool,
    has_on_update: bool,

    has_account_update: bool,
    #[pyo3(get)]
    start_timestamp: i64,
    execute_time: i64,
    verbose: bool,

    print_interval: MicroSec,
    #[pyo3(get)]
    last_timestamp: MicroSec,
    current_clock: MicroSec,
    loop_count: i64,

    on_clock_count: i64,
    on_tick_count: i64,
    on_update_count: i64,
    on_account_update_count: i64,
    last_print_tick_time: MicroSec,
    last_print_loop_count: i64,
    last_print_real_time: MicroSec,

    backtest_start_time: MicroSec,
    backtest_end_time: MicroSec,

    execute_mode: ExecuteMode,
    agent_id: String,

    config: MarketConfig,
    exchange_name: String,
    category: String,
    symbol: String,

    feed_stats: std::collections::BTreeMap<String, multi::FeedStats>,
    record: record::Record,
    /// The `start_proxy` that sent the message in progress, 0 if it is from this process.
    message_source: u64,
    /// Seconds without a sign of `start_proxy` until the run ends, 0: no limit.
    proxy_timeout: u64,
    /// Of the relay that the next run reads.
    proxy_status: Option<std::sync::Arc<ProxyStatus>>,
}

#[pymethods]
impl Runner {
    #[new]
    pub fn new() -> Self {
        Self {
            has_on_init: false,
            has_on_tick: false,
            has_on_clock: false,
            has_on_update: false,
            has_account_update: false,
            start_timestamp: 0,
            execute_time: -1, // -1 means infinite loop
            print_interval: SEC(5),
            execute_mode: ExecuteMode::BackTest,
            last_timestamp: 0,
            current_clock: 0,
            loop_count: 0,
            on_clock_count: 0,
            on_tick_count: 0,
            on_update_count: 0,
            on_account_update_count: 0,
            verbose: false,
            last_print_tick_time: 0,
            last_print_loop_count: 0,
            last_print_real_time: 0,

            backtest_start_time: 0,
            backtest_end_time: 0,

            agent_id: "".to_string(),
            config: MarketConfig::default(),
            exchange_name: "".to_string(),
            category: "".to_string(),
            symbol: "".to_string(),
            feed_stats: Default::default(),
            record: Default::default(),
            message_source: 0,
            proxy_timeout: 10,
            proxy_status: None,
        }
    }

    pub fn reset_count(&mut self) {
        self.on_clock_count = 0;
        self.on_tick_count = 0;
        self.on_update_count = 0;
        self.on_account_update_count = 0;

        self.start_timestamp = 0;
        self.last_timestamp = 0;
        self.current_clock = 0;
        self.loop_count = 0;

        self.last_print_tick_time = 0;
        self.last_print_loop_count = 0;
        self.last_print_real_time = 0;
    }

    /// Back test one agent on one market. For several markets use `back_test_multi`.
    ///
    /// `market` comes from `exchange.open_market(symbol)`. `start_time` and `end_time` are UTC
    /// microseconds. The replay covers whole UTC days: every stored day the period touches, so
    /// an `end_time` at midnight adds that day. Days that are not stored are skipped with a
    /// `UserWarning` that names them and the command to download them. Show it to the user.
    /// 0 means from the first or to the last stored day. Returns the `Session`.
    /// It is an error if no day of the period is stored, or if a stored file cannot be read.
    ///
    /// `session.total_profit` is realized profit after fees, in the quote currency, so do not
    /// subtract fees again. `session.profit` is before fees. The rates are `maker_fee` and
    /// `taker_fee` of `MarketCatalog.market(exchange, symbol)`. An open position is not valued.
    ///
    /// Callbacks, all optional:
    ///
    /// - `on_init(session)`: set `session.clock_interval_sec` here to get `on_clock`
    /// - `on_clock(session, clock)`: clock in us
    /// - `on_tick(session, side, price, size)`: every trade
    /// - `on_update(session, order)`: order changes and fills
    /// - `on_account_update(session, account)`
    /// - `on_backtest_trade(trade)`: every trade with its original ID, including the warm-up
    ///
    /// Orders are simulated from trades, without latency. A market order fills in full. Its price
    /// is the last trade of its own side (one `price_unit` off a later trade of the other side
    /// that crossed it), made worse by `market_order_price_slip`: an amount of price, not a rate.
    /// None means that of the market catalog, two price steps. A limit order fills at its own
    /// price when a trade of the other side goes through it (a trade at that very price is not
    /// enough), up to the size of the trade. Not reproduced: order book depth, queue position,
    /// market impact, funding, borrowing and rejected balances.
    ///
    /// Orders and cancels count as soon as the callback that sent them returns, without waiting
    /// for a trade: `session.position` is up to date in the next callback, and the next trade can
    /// fill a new limit order. Orders sent in `on_update` count at the latest with the next trade
    /// or, without `on_update`, at the end of the run.
    ///
    /// `execute_time` stops after that many seconds of data (0: no limit). `log_file` saves the
    /// session log, and an existing one is renamed, not overwritten. `catalog_version` fails if the embedded market catalog is another one.
    ///
    /// `session.run_info` tells what ran: code hash and parameters of the agent (`agent.params`,
    /// or its public number, text and bool attributes), data, fill model and `result` with
    /// `marked_profit` (open position valued at the last trade), `max_drawdown` and `daily`.
    /// `evaluate_from` (UTC us) also reports the time before and after it apart in
    /// `result["periods"]`. Choose settings with `explore` and use `evaluate` only to check them.
    ///
    /// Every run is kept in the data folder unless `record=False`, with your `note`, so that
    /// `rbot.runs` can count how many settings were tried on the same data. The more were
    /// tried, the more likely the best result is luck. `rbot.Study` manages such a search.
    #[pyo3(signature = (*, exchange, market, agent, start_time=0, end_time=0, execute_time=0, verbose=false, log_memory=true, log_file=None, catalog_version=None, evaluate_from=0, record=true, note=None, market_order_price_slip=None))]
    pub fn back_test(
        &mut self,
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        agent: &Bound<PyAny>,
        start_time: MicroSec,
        end_time: MicroSec,
        execute_time: i64,
        verbose: bool,
        log_memory: bool,
        log_file: Option<String>,
        catalog_version: Option<&str>,
        evaluate_from: MicroSec,
        record: bool,
        note: Option<String>,
        market_order_price_slip: Option<Decimal>,
    ) -> anyhow::Result<Py<Session>> {
        if let Some(expected) = catalog_version {
            let actual = rbot_lib::common::catalog_version();
            anyhow::ensure!(expected == actual, "catalog version mismatch (expected {expected}, embedded {actual})");
        }
        self.execute_time = execute_time;
        self.verbose = verbose;
        self.execute_mode = ExecuteMode::BackTest;

        self.update_market_info(market)?;
        self.update_agent_info(agent)?;
        self.check_requirements(exchange, agent, false, true)?;
        self.record = record::Record::new(record, note);
        if let Some(slip) = market_order_price_slip {
            self.record.set_price_slips([(self.agent_id.clone(), slip)])?;
        }
        self.record.set_period(start_time, end_time, evaluate_from)?;
        let missing = missing::check_period(market, start_time, end_time, execute_time)?;
        self.record.add_stored(market, start_time, end_time, missing);
        self.record.whole_days(execute_time)?;

        let (start_time, end_time, receiver) =
            Self::open_backtest_receiver(market, start_time, end_time)?;

        self.backtest_start_time = start_time;
        self.backtest_end_time = end_time;

        if verbose {
            self.print_archive_info(market);
        }

        // let bar = ProgressBar::new()
        let self_ref = self;

        self_ref.run(
            exchange,
            market,
            &receiver,
            agent,
            false,
            log_memory,
            log_file,
            &mut |_, _remain_time| {},
        )
    }

    /// Back test one agent on several markets, with trades replayed in time order.
    ///
    /// `markets` maps a name to `(exchange, market)`. The period is `[start_time, end_time)`
    /// in UTC us, and every market must hold every UTC day in it. Returns the sessions by name.
    ///
    /// `session.total_profit` is realized profit after fees, so do not subtract fees again.
    /// `session.profit` is before fees. The rates are `maker_fee` and `taker_fee` of
    /// `MarketCatalog.market(exchange, symbol)`. An open position is not valued. Each market
    /// uses its own quote currency. Convert before adding.
    ///
    /// Callbacks, all optional. `sessions` is a dict from market name to `Session`:
    ///
    /// - `on_init(sessions)`: set the same `clock_interval_sec` on every session
    /// - `on_clock(sessions, clock)`: one clock for all markets, in us
    /// - `on_tick(sessions, name, side, price, size)`
    /// - `on_update(sessions, name, order)`
    /// - `on_account_update(sessions, name, account)`
    /// - `on_backtest_trade(name, trade)`: every trade with its original ID, including the warm-up
    ///
    /// Orders and cancels reach the exchange after `order_latency_ms`, so a limit order can
    /// still fill before its cancel arrives. `market_order` returns a `New` order. Fills arrive
    /// in `on_update`. A market order fills at later trades of the same side, up to their size
    /// if `cap_to_trade_volume`. `max_price_age_sec` rejects new orders with `ValueError` on a
    /// market whose last trade is older (0: off). See also `session.price_age_sec`.
    /// Set `order_latency_ms=0, cap_to_trade_volume=False` for the fills of `back_test`.
    /// `market_order_price_slip={name: amount}` replaces the amount of price by which market
    /// orders of that market fill worse than the trade. Other markets keep that of the catalog.
    ///
    /// `log_file` saves one log for each market: "run.log" becomes "run-<name>.log". Each session
    /// has its own `run_info`. See `back_test` for it and for `evaluate_from`, `record` and `note`.
    ///
    /// Not reproduced: order book depth, queue position, market impact, rejected balances,
    /// transfers between exchanges, funding, borrowing and currency conversion.
    #[pyo3(signature = (*, markets, agent, start_time, end_time, execute_time=0, verbose=false, log_memory=true, order_latency_ms=100, cap_to_trade_volume=true, max_price_age_sec=0.0, catalog_version=None, log_file=None, evaluate_from=0, record=true, note=None, market_order_price_slip=None))]
    #[allow(clippy::too_many_arguments)]
    pub fn back_test_multi(
        &mut self,
        markets: &Bound<pyo3::types::PyDict>,
        agent: &Bound<PyAny>,
        start_time: MicroSec,
        end_time: MicroSec,
        execute_time: i64,
        verbose: bool,
        log_memory: bool,
        order_latency_ms: i64,
        cap_to_trade_volume: bool,
        max_price_age_sec: f64,
        catalog_version: Option<&str>,
        log_file: Option<String>,
        evaluate_from: MicroSec,
        record: bool,
        note: Option<String>,
        market_order_price_slip: Option<std::collections::BTreeMap<String, Decimal>>,
    ) -> anyhow::Result<Py<pyo3::types::PyDict>> {
        if let Some(expected) = catalog_version {
            let actual = rbot_lib::common::catalog_version();
            anyhow::ensure!(expected == actual, "catalog version mismatch (expected {expected}, embedded {actual})");
        }
        let simulation = multi::simulation(order_latency_ms, cap_to_trade_volume, max_price_age_sec)?;
        self.record = record::Record::new(record, note);
        self.record.set_price_slips(market_order_price_slip.unwrap_or_default())?;
        self.record.set_period(start_time, end_time, evaluate_from)?;
        self.run_multi(markets, agent, start_time, end_time, execute_time, verbose, log_memory, log_file, simulation)
    }

    /// Run one agent on several live markets with simulated orders. Needs a network connection.
    ///
    /// Takes the same agent, callbacks and fill model as `back_test_multi` (`on_backtest_trade` is
    /// not called), and also returns the sessions by name. `markets` maps a name to
    /// `(exchange, market)`. No API keys are used and no real orders are sent. Downloads recent
    /// trades of every market first unless `no_download`.
    ///
    /// Stops `execute_time` seconds after the bid and ask of every market are known (0: no limit).
    /// It is an error if that takes longer than `execute_time` and 10 minutes.
    /// Ctrl-C also stops it. Both return the sessions. An exception of the agent is raised.
    ///
    /// Differences from `back_test_multi`:
    ///
    /// - A market without trades yet starts from the best prices of its order book. Later prices
    ///   come from trades only.
    /// - Trades come in the order they arrive. `session.timestamp` is the time of this computer,
    ///   and orders reach the exchange `order_latency_ms` after it.
    /// - `on_clock` is called without trades too, once every market has a later trade or
    ///   `clock_delay_ms` after the clock. `timestamp` and bars show the time of the clock.
    /// - While a market is disconnected `session.stream_ready` is False and new orders raise
    ///   `ValueError`. Trades missed then cannot fill orders.
    ///
    /// `log_file`, `record`, `note` and `market_order_price_slip` are those of `back_test_multi`.
    /// `runner.feed_stats` then tells the delay, late trades and outages of each market.
    #[pyo3(signature = (*, markets, agent, execute_time=0, order_latency_ms=100, cap_to_trade_volume=true, max_price_age_sec=0.0, clock_delay_ms=500, no_download=false, verbose=true, log_memory=true, log_file=None, record=true, note=None, market_order_price_slip=None))]
    #[allow(clippy::too_many_arguments)]
    pub fn dry_run_multi(
        &mut self,
        markets: &Bound<pyo3::types::PyDict>,
        agent: &Bound<PyAny>,
        execute_time: i64,
        order_latency_ms: i64,
        cap_to_trade_volume: bool,
        max_price_age_sec: f64,
        clock_delay_ms: i64,
        no_download: bool,
        verbose: bool,
        log_memory: bool,
        log_file: Option<String>,
        record: bool,
        note: Option<String>,
        market_order_price_slip: Option<std::collections::BTreeMap<String, Decimal>>,
    ) -> anyhow::Result<Py<pyo3::types::PyDict>> {
        anyhow::ensure!(0 <= execute_time, "execute_time must be 0 (no limit) or positive");
        anyhow::ensure!((0..=60_000).contains(&clock_delay_ms), "clock_delay_ms must be between 0 and 60000");
        let simulation = multi::simulation(order_latency_ms, cap_to_trade_volume, max_price_age_sec)?;
        self.record = record::Record::new(record, note);
        self.record.set_price_slips(market_order_price_slip.unwrap_or_default())?;
        self.run_multi_live(markets, agent, execute_time, verbose, log_memory, log_file, no_download,
            clock_delay_ms * 1000, order_latency_ms * 1000, simulation)
    }

    /// Feed of each market in the last `dry_run_multi`, by name: `trades`, `lag_ms_p50` and
    /// `lag_ms_p99` (receive time minus trade time), `late_trades` (arrived after `on_clock` for
    /// a later time), `outages` and `outage_sec`.
    #[getter]
    pub fn get_feed_stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
        let result = pyo3::types::PyDict::new(py);
        for (name, stats) in &self.feed_stats {
            pyo3::types::PyDictMethods::set_item(&result, name, stats.to_dict(py)?)?;
        }
        Ok(result)
    }

    /// Run one agent on one live market with simulated orders. Needs a network connection.
    ///
    /// Takes the same agent as `back_test`. Market orders fill at the prices of the current order
    /// book, and orders count as soon as the callback that sent them returns. Downloads recent
    /// trades first unless `no_download`.
    /// `execute_time` stops after that many seconds (0: no limit). `client` reads the market
    /// data from a process running `start_proxy` instead of the exchange. The run ends with an
    /// error if that process, or its stream of the market, is gone for `proxy_timeout` seconds
    /// (0: wait without a limit, otherwise at least 3). `log_file` saves the session log, and an existing one is renamed, not overwritten. `record` and `note` are
    /// those of `back_test`. Returns the `Session`.
    #[pyo3(signature = (*, exchange, market, agent, log_memory=false, execute_time=0, verbose=false, log_file=None, client=false, no_download=false, record=true, note=None, proxy_timeout=10))]
    pub fn dry_run(
        &mut self,
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        agent: &Bound<PyAny>,
        log_memory: bool,
        execute_time: i64,
        verbose: bool,
        log_file: Option<String>,
        client: bool,
        no_download: bool,
        record: bool,
        note: Option<String>,
        proxy_timeout: u64,
    ) -> anyhow::Result<Py<Session>> {
        self.set_proxy_timeout(proxy_timeout)?;
        self.record = record::Record::new(record, note);
        self.execute_time = execute_time;
        self.verbose = verbose;
        self.execute_mode = ExecuteMode::Dry;

        self.update_market_info(market)?;
        self.update_agent_info(agent)?;
        self.check_requirements(exchange, agent, client, no_download)?;

        let exchange_name = self.exchange_name.clone();
        let category = self.category.clone();
        let symbol = self.symbol.clone();
        let agent_id = self.agent_id.clone();

        if client {
            let receiver = self.open_relay(exchange)?;

            self.run(
                exchange,
                market,
                &receiver,
                agent,
                client,
                log_memory,
                log_file,
                &mut |_, _| {},
            )
        } else {
            self.prepare_data(exchange, market, no_download)?;

            let receiver = MARKET_HUB.subscribe(&exchange_name, &category, &symbol, &agent_id)?;

            self.run(
                exchange,
                market,
                &receiver,
                agent,
                client,
                log_memory,
                log_file,
                &mut |_, _| {},
            )
        }
    }

    /// Run one agent on one live market with REAL orders. Needs API keys.
    ///
    /// Orders are refused until `exchange.enable_order_with_my_own_risk` is set to True.
    /// Refused in a process that was started with the environment variable `RBOT_PUBLIC_ONLY`.
    /// Orders use real money, so check the agent with `back_test` and `dry_run` first.
    /// Arguments are the same as for `dry_run`. Returns the `Session`.
    #[pyo3(signature = (*,exchange,  market, agent, log_memory=false, execute_time=0, verbose=false, log_file=None, client=false, no_download=false, record=true, note=None, proxy_timeout=10))]
    pub fn real_run(
        &mut self,
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        agent: &Bound<PyAny>,
        log_memory: bool,
        execute_time: i64,
        verbose: bool,
        log_file: Option<String>,
        client: bool,
        no_download: bool,
        record: bool,
        note: Option<String>,
        proxy_timeout: u64,
    ) -> anyhow::Result<Py<Session>> {
        rbot_lib::common::refuse_if_public_only("real_run")?;
        self.set_proxy_timeout(proxy_timeout)?;
        self.record = record::Record::new(record, note);
        self.update_market_info(market)?;
        self.update_agent_info(agent)?;

        self.execute_time = execute_time;
        self.verbose = verbose;
        self.execute_mode = ExecuteMode::Real;
        self.check_requirements(exchange, agent, client, no_download)?;

        let exchange_name = self.exchange_name.clone();
        let category = self.category.clone();
        let symbol = self.symbol.clone();
        let agent_id = self.agent_id.clone();

        if client {
            Session::require_streams(exchange, market)?;
            let receiver = self.open_relay(exchange)?;

            self.run(
                exchange,
                market,
                &receiver,
                agent,
                client,
                log_memory,
                log_file,
                &mut |_s, _rt| {},
            )
        } else {
            self.prepare_data(exchange, market, no_download)?;
            let receiver = MARKET_HUB.subscribe(&exchange_name, &category, &symbol, &agent_id)?;

            self.run(
                exchange,
                market,
                &receiver,
                agent,
                client,
                log_memory,
                log_file,
                &mut |_s, _rt| {},
            )
        }
    }

    /// Relay live market data to other processes on this machine that run with `client=True`.
    /// Open the market streams first. Runs until Ctrl-C.
    ///
    /// Order books are served on 127.0.0.1:8080. It is an error if that port is taken, for
    /// example by another `start_proxy`, and then nothing is relayed.
    ///
    /// Receivers get a sign of life every second, also without trades, and are told when this ends.
    /// They are told too when the stream of their market reconnects or ends. Prints such changes.
    ///
    /// A receiver whose `production` differs from the relayed market ends with an error. Use the
    /// same version of rbot on both sides.
    pub fn start_proxy(&mut self, py: Python) -> anyhow::Result<()> {
        self.execute_mode = ExecuteMode::Real;

        // The time tells proxies apart, because only one can hold the port at a time.
        let source = NOW() as u64;
        // Before the first trade is sent: two proxies would send every trade twice.
        let boards = BoardServer::start(BOARD_ADDRESS, source)?;
        let receiver = MARKET_HUB.subscribe_all()?;
        let sender = UdpSender::open();
        let beat = |running| {
            if let Err(e) = sender.send_message(&BroadcastMessage::beat(source, running)) {
                log::warn!("Failed to send a sign of life: {e}");
            }
        };

        let mut states = std::collections::BTreeMap::new();
        let mut beat_feeds = || {
            let feeds = MARKET_HUB.feeds();
            for (key, state) in &feeds {
                if states.get(key).unwrap_or(&FeedState::Connected) != state {
                    let what = match state {
                        FeedState::Connected => "is connected again",
                        FeedState::Reconnecting => "lost its connection and reconnects",
                        FeedState::Ended => "ended. Open the market again or restart this process",
                    };
                    println!("WARNING: the stream of {} {} {what}", key.exchange, key.symbol);
                }
                if let Err(e) = sender.send_message(&BroadcastMessage::feed_beat(source, key.clone(), *state)) {
                    log::warn!("Failed to send the state of a stream: {e}");
                }
            }
            states = feeds;
        };
        if MARKET_HUB.feeds().is_empty() {
            println!("WARNING: no market stream is open. Call open_market_stream() before start_proxy()");
        }

        let mut relay = || -> anyhow::Result<()> { loop {
            beat(true);
            beat_feeds();
            // Python threads and Ctrl-C get their turn, also while trades arrive without a pause.
            py.check_signals()?;
            anyhow::ensure!(boards.is_running(), "the order book server stopped");
            py.detach(|| {
                let checked = Instant::now();
                while let Some(wait) = STREAM_CHECK.checked_sub(checked.elapsed()) {
                    match receiver.recv_timeout(wait) {
                        Ok(mut message) => {
                            message.source = source;
                            if let Err(e) = sender.send_message(&message) {
                                log::warn!("Failed to send message: {e}: {message:?}");
                            }
                        }
                        Err(RecvTimeoutError::Timeout) => break,
                        Err(e) => return Err(e),
                    }
                }
                Ok(())
            })?;
        } };
        let result = relay();
        // While `boards` still holds the port, so that it cannot follow the first beat of a new proxy.
        beat(false);
        result
    }
}

const MAX_WARMUP_STEPS: i64 = 500;

/// How often a live run checks its streams and Ctrl-C, also while no trades arrive.
const STREAM_CHECK: Duration = Duration::from_secs(1);

impl Runner {
    fn set_proxy_timeout(&mut self, seconds: u64) -> anyhow::Result<()> {
        // Beats come once per second, and one may get lost.
        anyhow::ensure!(seconds == 0 || 3 <= seconds, "proxy_timeout must be 0 (no limit) or at least 3 seconds");
        self.proxy_timeout = seconds;
        Ok(())
    }

    /// The trades that `start_proxy` sends from another process.
    fn open_relay(&mut self, exchange: &Bound<PyAny>) -> anyhow::Result<Receiver<BroadcastMessage>> {
        let production = exchange.getattr("production")?.extract()?;
        let (receiver, status) = UdpReceiver::open_channel(&self.exchange_name, &self.category, &self.symbol,
            &self.agent_id, production)?;
        self.proxy_status = Some(status);
        Ok(receiver)
    }

    pub fn agent_id(&self) -> String {
        "".to_string()
    }

    pub fn print_archive_info(&self, market: &Bound<PyAny>) {
        let info = self.archive_status(market);

        println!("ARCHIVE has data [{}]", info);
    }

    pub fn prepare_data(
        &self,
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        no_download: bool,
    ) -> anyhow::Result<()> {
        // prepare market data
        // 1. start market & user stream
        // 2. download market data
        Python::attach(|py| {
            if self.execute_mode == ExecuteMode::Real || self.execute_mode == ExecuteMode::Dry {
                market.call_method0("open_market_stream")?;

                if self.verbose {
                    println!("--- open market stream ---");
                    flush_log();
                }
            }

            if self.execute_mode == ExecuteMode::Real {
                exchange.call_method0("open_user_stream")?;
                Session::require_streams(exchange, market)?;

                if self.verbose {
                    println!("--- open user stream ---");
                    flush_log();
                }
            }

            if !no_download && matches!(self.execute_mode, ExecuteMode::Real | ExecuteMode::Dry)
            {
                if self.verbose {
                    println!("--- start download log data ---");
                    flush_log();
                }

                let kwargs =
                    vec![("connect_ws", true), ("verbose", self.verbose)];

                let kwargs = kwargs.into_py_dict(py)?;
                market.call_method("download", (5, ), Some(&kwargs))?;
                log::debug!("download_latest is done");
            }

            Ok::<(), anyhow::Error>(()) // Add type annotation for Result
        })?;

        if self.verbose {
            self.print_archive_info(market);
        }

        Ok(())
    }

    fn check_requirements(
        &self,
        exchange: &Bound<PyAny>,
        agent: &Bound<PyAny>,
        client: bool,
        no_download: bool,
    ) -> anyhow::Result<()> {
        let mut required = if agent.hasattr("required_capabilities")? {
            agent.getattr("required_capabilities")?.extract::<Vec<String>>()?
        } else {
            Vec::new()
        };
        if !exchange.hasattr("capabilities")? {
            anyhow::ensure!(required.is_empty(), "exchange has no capability declaration");
            return Ok(());
        }
        if self.execute_mode == ExecuteMode::Real {
            required.push("open_orders".into());
            if !client {
                required.push("user_stream".into());
            }
        }
        let live = !client && self.execute_mode != ExecuteMode::BackTest;
        // download() skips archive / recent trades an exchange declares
        // unsupported (Hyperliquid), so those only need to be declared.
        let mut declared: Vec<&str> = Vec::new();
        if live {
            required.extend(["trade_stream".into(), "board_stream".into()]);
            if !no_download {
                declared.extend(["archive", "recent_trades"]);
            }
        }
        if required.is_empty() && declared.is_empty() {
            return Ok(());
        }
        let caps = exchange.call_method1("capabilities", (self.config.clone(),))?;
        if live && !no_download && (!caps.contains("trades_range")?
            || !caps.get_item("trades_range")?.get_item("supported")?.extract::<bool>()?)
        {
            required.push("klines".into());
        }
        let mut failures = Vec::new();
        for name in declared {
            let code = if caps.contains(name)? {
                caps.get_item(name)?.get_item("code")?.extract::<String>()?
            } else {
                "unverified".to_string()
            };
            if code == "unverified" {
                failures.push(format!("{name} [unverified] declare it supported or unsupported"));
            }
        }
        for name in required {
            if !caps.contains(&name)? {
                failures.push(format!("{name} [unverified] unknown capability"));
                continue;
            }
            let entry = caps.get_item(&name)?;
            if !entry.get_item("supported")?.extract::<bool>()? {
                let code = entry.get_item("code")?.extract::<String>()?;
                let reason = entry.get_item("reason")?.extract::<String>()?;
                failures.push(format!("{name} [{code}] {reason}"));
            }
        }
        anyhow::ensure!(failures.is_empty(), "{}/{}: {}", self.exchange_name,
            self.config.unified_symbol, failures.join(", "));
        Ok(())
    }

    pub fn update_market_info(&mut self, market: &Bound<PyAny>) -> Result<(), PyErr> {
        let market_config = market.getattr("config")?;
        let market_config = market_config.extract::<MarketConfig>()?;

        self.config = market_config.clone();
        self.exchange_name = market_config.exchange_name;
        self.category = market_config.trade_category;
        self.symbol = market_config.trade_symbol;

        Ok(())
    }

    pub fn update_agent_info(&mut self, agent: &Bound<PyAny>) -> Result<(), PyErr> {
        self.has_on_init = has_method(agent, "on_init");
        self.has_on_clock = has_method(agent, "on_clock");
        self.has_on_tick = has_method(agent, "on_tick");
        self.has_on_update = has_method(agent, "on_update");
        self.has_account_update = has_method(agent, "on_account_update");

        if (!self.has_on_init)
            && (!self.has_on_clock)
            && (!self.has_on_tick)
            && !(self.execute_mode == ExecuteMode::BackTest && has_method(agent, "on_backtest_trade"))
            && (!self.has_on_update)
            && (!self.has_account_update)
        {
            log::error!("Agent has no method to call. Please implement at least one of on_init, on_clock, on_tick, on_update, on_account_update");
            return Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                "Agent has no method to call. Please implement at least one of on_init, on_clock, on_tick, on_update, on_account_update",
            ));
        }

        if self.verbose {
            println!(
                "has_on_init:        {}",
                if self.has_on_init { "YES" } else { " no  " }
            );
            println!(
                "has_on_clock:       {}",
                if self.has_on_clock { "YES" } else { " no  " }
            );
            println!(
                "has_on_tick:        {}",
                if self.has_on_tick { "YES" } else { " no  " }
            );
            println!(
                "has_on_update:      {}",
                if self.has_on_update { "YES" } else { " no  " }
            );
            println!(
                "has_account_update: {}",
                if self.has_account_update {
                    "YES"
                } else {
                    " no  "
                }
            );
            flush_log();
        }

        let agent_class = agent.getattr("__class__").unwrap();
        let agent_name = agent_class.getattr("__name__").unwrap();
        let agent_name = agent_name.extract::<String>().unwrap();
        log::info!("Agent name: {}", agent_name);

        self.agent_id = agent_name.to_string();

        Ok(())
    }

    fn create_session(
        &self,
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        client_mode: bool,
        log_memory: bool,
        log_file: Option<String>,
    ) -> PyResult<Py<Session>> {
        Python::attach(|py| {
            let session_name = self.agent_id.clone();

            let mut session = Session::new(
                exchange,
                market,
                self.execute_mode.clone(),
                client_mode,
                Some(&session_name),
                log_memory,
            )?;
            self.record.apply_price_slip(&session_name, &mut session);

            if let Some(log_file) = log_file {
                // Never trade without the record the user asked for.
                session.open_log(&log_file).map_err(|e| {
                    pyo3::exceptions::PyOSError::new_err(format!("cannot open log_file {log_file}: {e}"))
                })?;
            } else if !log_memory {
                log::warn!(
                    "log_memory and log_file are both false. Please set one of them to true."
                );
                println!("WARNING: log_memory and log_file are both false. Please set one of them to true.");
            }

            Py::new(py, session)
        })
    }

    /// From here on the agent sees the message, and boards of the proxy that sent it. Not before:
    /// callbacks of earlier messages and `on_clock` still see the market of the proxy before.
    fn update_session(&self, session: &mut Session, message: &MarketMessage) -> Vec<Order> {
        if self.message_source != 0 {
            let old = std::mem::replace(&mut session.relay_source, self.message_source);
            if old != 0 && old != self.message_source {
                println!("WARNING: another start_proxy relays the market now. Trades in between are missing");
            }
        }
        session.on_message(message)
    }

    pub fn execute_message_update_session(
        &mut self,
        py_session: &Py<Session>,
        message: &MarketMessage,
    ) -> anyhow::Result<Vec<Order>> {
        Python::attach(|py| {
            let mut session = py_session.borrow_mut(py);
            let events = self.update_session(&mut session, message);
            self.last_timestamp = session.get_timestamp();

            Ok(events)
        })
    }

    pub fn execute_message(
        &mut self,
        py_session: &Py<Session>,
        agent: &Bound<PyAny>,
        message: &MarketMessage,
        interval_sec: i64,
    ) -> anyhow::Result<()> {
        Python::attach(|py| {
            self.on_message(&py, agent, py_session, message, interval_sec)
        })?;

        Ok(())
    }

    pub fn run<M: Into<(u64, MarketMessage)>, F>(
        &mut self,
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        // Each message with the `start_proxy` that sent it, 0 for this process.
        receiver: &Receiver<M>,
        agent: &Bound<PyAny>,
        client_mode: bool,
        log_memory: bool,
        log_file: Option<String>,
        print_progress: &mut F,
    ) -> anyhow::Result<Py<Session>>
    where
        F: FnMut(&Py<Session>, i64),
    {
        // A clock left from an earlier run would keep on_clock silent.
        self.reset_count();
        self.print_interval = if self.execute_mode == ExecuteMode::BackTest { SEC(60 * 60) } else { SEC(5) };

        let object = exchange.as_borrowed();
        let exchange_status = object.getattr("production").unwrap();
        let production: bool = exchange_status.extract().unwrap();

        let duration = microsec_to_sec(self.backtest_end_time - self.backtest_start_time);
        //let mut bar= RunningBar::new(duration);
        let mut bar = PyRunningBar::new();

        if self.verbose {
            if self.execute_mode == ExecuteMode::BackTest {
                bar.init(duration, true, true, true);
            }
            else {
                bar.init(duration, false, true, true);
            }


            if production {
                bar.print("========= CONNECT PRODUCTION NET  ==========");
            } else {
                bar.print("--------- connect test net  ----------------");
            }

            match self.execute_mode {
                ExecuteMode::Real => println!("************   REAL MODE   ****************"),
                ExecuteMode::Dry => println!("------------   dry run mode   -------------"),
                ExecuteMode::BackTest => println!("///////////    backtest mode   ////////////"),
            }

            bar.print(&format!("market: {}, ", self.exchange_name));
            bar.print(&format!("agent_id: {}, ", self.agent_id));
            bar.print(&format!("log_memory: {}, ", log_memory));
            bar.print(&format!("duration: {}[sec], ", self.execute_time));

            if let Some(file) = log_file.clone() {
                bar.print(&format!("logfile: {}", file));
            }
            if client_mode {
                bar.print("Client mode");
            }

            match self.execute_mode {
                ExecuteMode::Real => {
                    bar.print("************      START     ****************");
                }
                ExecuteMode::Dry => {
                    bar.print("------------      START        -------------");
                }
                ExecuteMode::BackTest => {
                    let days = microsec_to_sec(self.backtest_end_time - self.backtest_start_time)
                        / 24        // days
                        / 60        // hour
                        / 60; // min
                    println!(
                        "backtest from={} to={}[{}days]",
                        date_time_string(self.backtest_start_time),
                        date_time_string(self.backtest_end_time),
                        days
                    );
                    bar.print("///////////       START        ////////////");
                }
            }

            flush_log();
        }

        // Subscribe before REST synchronization and on_init, including orders without client IDs.
        let private = if self.execute_mode == ExecuteMode::Real && exchange.hasattr("_user_feed")? {
            let feed = exchange.getattr("_user_feed")?;
            let feed = feed.extract::<pyo3::PyRef<'_, rbot_lib::common::UserFeed>>().map_err(PyErr::from)?;
            Some(feed.subscribe(&self.config))
        } else {
            None
        };
        // A back test ends with its data. A live run that can receive no more is a failure:
        // returning normally would hide that open orders and positions are left unattended.
        // The hub keeps its queues open, so ask the streams themselves. While one reconnects
        // it is alive and the run waits. With client_mode the trades come from another process.
        let backtest = self.execute_mode == ExecuteMode::BackTest;
        let real = self.execute_mode == ExecuteMode::Real;
        let mut streams = Vec::new();
        if !backtest && (real || !client_mode) {
            streams.push((market, "market_stream_alive"));
        }
        if real {
            streams.push((exchange, "user_stream_alive"));
        }
        let execute_time = self.execute_time;
        let started = std::cell::Cell::new(None::<Instant>);
        let checked = std::cell::Cell::new(Instant::now());
        // Trades from here on belong to a study's holdout.
        let closed_from = std::cell::Cell::new(None::<MicroSec>);
        let held_back = std::cell::Cell::new(false);
        let proxy = self.proxy_status.take().map(|status| proxy_watch::ProxyWatch::new(
            status, format!("{} {}", self.exchange_name, self.symbol), self.proxy_timeout));
        let receive = || -> anyhow::Result<Option<(u64, MarketMessage)>> {
            if backtest {
                return match receiver.recv().map(|message| message.into().1) {
                    // The replay stops here, so the result would cover only a part of the period.
                    Ok(MarketMessage::ErrorMessage(e)) => anyhow::bail!("back test data is incomplete: {e}"),
                    // Before any callback, or the agent would see it. `execute_time` counts from the
                    // first trade after the warm-up, so a replay can go on after its period.
                    Ok(MarketMessage::Trade(trade)) if closed_from.get().is_some_and(|limit| limit <= trade.time) => {
                        held_back.set(true);
                        Ok(None)
                    }
                    message => Ok(message.ok().map(|message| (0, message))),
                };
            }
            let mut idle = false;
            loop {
                if STREAM_CHECK <= checked.get().elapsed() {
                    checked.set(Instant::now());
                    exchange.py().check_signals()?;
                    for (object, property) in &streams {
                        if object.hasattr(property)? && !object.getattr(property)?.extract::<bool>()? {
                            anyhow::bail!("stream ended and will not reconnect: {property} is not true");
                        }
                    }
                    if let Some(proxy) = &proxy {
                        proxy.check()?;
                    }
                }
                // Without trades only the local clock can tell that execute_time is over.
                if idle && 0 < execute_time && started.get().is_some_and(|start: Instant|
                    Duration::from_secs(execute_time as u64) < start.elapsed())
                {
                    return Ok(None);
                }
                // Until the next check is due, however often private events come.
                let wait = STREAM_CHECK.saturating_sub(checked.get().elapsed());
                let event = match &private {
                    None => receiver.recv_timeout(wait).map(M::into),
                    Some(feed) => crossbeam_channel::select! {
                        recv(feed.receiver) -> event => event.map(|message| (0, message)).map_err(|_| RecvTimeoutError::Disconnected),
                        recv(receiver) -> event => match event.map(M::into) {
                            // Only this exchange instance may supply private events.
                            Ok((_, MarketMessage::Order(_) | MarketMessage::Fee(_) | MarketMessage::Account(_))) => continue,
                            public => public.map_err(|_| RecvTimeoutError::Disconnected),
                        },
                        default(wait) => Err(RecvTimeoutError::Timeout),
                    },
                };
                match event {
                    Ok((_, MarketMessage::ErrorMessage(e))) => anyhow::bail!("market data stream ended: {e}"),
                    Ok(message) => return Ok(Some(message)),
                    Err(RecvTimeoutError::Disconnected) => {
                        anyhow::bail!("market data stream closed unexpectedly")
                    }
                    Err(RecvTimeoutError::Timeout) => idle = true,
                }
            }
        };

        if backtest {
            self.check_holdout(exchange.py(), std::iter::once((exchange, market)))?;
        }
        let py_session = self.create_session(exchange, market, client_mode, log_memory, log_file)?;

        let sessions = vec![(self.config.unified_symbol.clone(), py_session.clone_ref(exchange.py()))];
        self.begin_record(agent, &sessions)?;
        closed_from.set(self.record.closed_from);
        let result = (|| -> anyhow::Result<()> {
        self.call_agent_on_init(agent, &py_session)?;
        let interval_sec = self.get_clock_interval(&py_session)?;

        // An opt-in tape observer sees the original IDs, including warm-up prints.
        // No Session is supplied, and live modes never dispatch this callback.
        let observe = self.execute_mode == ExecuteMode::BackTest
            && has_method(agent, "on_backtest_trade");
        let observe_trade = |runner: &mut Self, message: &MarketMessage| -> PyResult<()> {
            match message {
                MarketMessage::Trade(trade) if observe => runner.observe(agent, (trade.clone(),), trade.time),
                _ => Ok(()),
            }
        };

        // warm up loop
        let mut warm_up_step: i64 = 1;
        let mut held = Vec::new(); // events of orders that on_init sent
        while let Some((source, message)) = receive()? {
            self.message_source = source;
            observe_trade(self, &message)?;
            held.extend(self.execute_message_update_session(&py_session, &message)?);

            log::debug!("warm up loop {:?}:{:?}", warm_up_step, message);

            if self.is_session_initialized(&py_session) {
                break;
            }

            if MAX_WARMUP_STEPS <= warm_up_step {
                break;
            }

            warm_up_step += 1;
        }
        if !real {
            Python::attach(|py| self.tell_orders(&py, agent, &py_session, &held, None))?;
        }

        // main loop
        let mut remain_time: i64 = 0;
        let loop_start_time = NOW();
        started.set(Some(Instant::now()));

        while let Some((source, message)) = receive()? {
            self.message_source = source;
            //------- MAIN LOOP ---------
            observe_trade(self, &message)?;
            self.execute_message(&py_session, agent, &message, interval_sec)?;
            self.loop_count += 1;

            //-------print status etc.
            // break if the running time exceeceds the loop_duration
            if self.start_timestamp == 0 {
                self.start_timestamp = self.last_timestamp;
                log::debug!("start_timestamp: {}", time_string(self.start_timestamp));
            } else if 0 < self.execute_time {
                remain_time = self.start_timestamp + SEC(self.execute_time) - self.last_timestamp;

                if remain_time < 0 {
                    log::debug!("remain_time out break");
                    break;
                }
            }

            if self.print_interval < self.last_timestamp - self.last_print_tick_time
                || self.last_print_tick_time == 0
            {
                if self.verbose {
                    // progress message
                    print_progress(&py_session, remain_time);
                    let progress = self.progress_string(remain_time);
                    bar.message(&progress);

                    if self.execute_mode == ExecuteMode::BackTest {
                        let sec_processed =
                            microsec_to_sec(self.last_timestamp - self.start_timestamp);
                        bar.set_progress(sec_processed);
                    }

                    // profit message
                    let profit = self.get_profit(&py_session);

                    if self.last_timestamp != 0 {
                        let execute_duration_sec =
                            (self.last_timestamp - self.start_timestamp) / MICRO_SECOND;

                        if 60 < execute_duration_sec {
                            bar.profit(&calc_class(
                                &self.config,
                                profit.to_f64().unwrap(),
                                execute_duration_sec / 60,
                            ));
                        }
                    }

                    // other info
                    let (limit_buy_count, limit_sell_count, market_buy_count, market_sell_count) =
                        self.get_session_info(&py_session);

                    let order_string = format!("{:>6}[Limit/Buy]  {:>6}[Limit/Sell]  {:>6}[Market/Buy]  {:>6}[Market/Sell]",
                            format_number(limit_buy_count), 
                            format_number(limit_sell_count),
                            format_number(market_buy_count), 
                            format_number(market_sell_count));

                    bar.order(&order_string);

                    for line in get_agent_message() {
                        bar.print(&line);
                    }
                }
                self.last_print_tick_time = self.last_timestamp;
            }
        }
        for line in get_agent_message() {
            bar.print(&line);
        }

        if held_back.get() {
            println!("WARNING: the run stopped before execute_time was over, because a study holds back the data after it");
        }
        self.print_run_result(loop_start_time);
        Ok(())
        })();
        // Also after an error, or the log would not tell that the run failed.
        self.end_record(exchange.py(), &sessions, &result);
        result?;

        Ok(py_session)
    }

    fn get_profit(&self, py_session: &Py<Session>) -> Decimal {
        let profit = Python::attach(|py| {
            let profit = py_session.getattr(py, "total_profit").unwrap();
            let profit: Decimal = profit.extract(py).unwrap();
            profit
        });

        profit
    }

    fn get_session_info(&self, py_session: &Py<Session>) -> (i64, i64, i64, i64) {
        let result = Python::attach(|py| {
            let count = py_session.getattr(py, "limit_buy_count").unwrap();
            let limit_buy_count: i64 = count.extract(py).unwrap();

            let count = py_session.getattr(py, "limit_sell_count").unwrap();
            let limit_sell_count: i64 = count.extract(py).unwrap();

            let count = py_session.getattr(py, "market_buy_count").unwrap();
            let market_buy_count: i64 = count.extract(py).unwrap();

            let count = py_session.getattr(py, "market_sell_count").unwrap();
            let market_sell_count: i64 = count.extract(py).unwrap();

            //let message = py_session.getattr(py, "message").unwrap();
            //let message: Vec<String> = message.extract(py).unwrap();

            (
                limit_buy_count,
                limit_sell_count,
                market_buy_count,
                market_sell_count,
            )
        });

        result
    }

    fn print_run_result(&self, loop_start_time: i64) {
        if self.verbose {
            println!(
                "\n--- end run --- {} ({}[rec])",
                time_string(self.last_timestamp),
                self.loop_count
            );

            println!("Done running agent");

            let process_duration = self.last_timestamp - self.start_timestamp;
            println!(
                "Process duration: {} [Days] ({} sec)",
                process_duration / SEC(60 * 60 * 24),
                process_duration / 1_000_000
            );

            let elapsed = (NOW() - loop_start_time) / 1_000_000;
            println!("Elapsed time: {} sec", elapsed);
            println!("Loop count: {}", self.loop_count);
            if 0 < elapsed {
                println!("Loop per sec: {}", self.loop_count / elapsed);
            }
            println!("on_tick count: {}", self.on_tick_count);
            println!("on_clock count: {}", self.on_clock_count);
            println!("on_update count: {}", self.on_update_count);
            println!("on_account_update count: {}", self.on_account_update_count);
        }
    }

    fn progress_string(&self, remain_time: MicroSec) -> String {
        let time = format!(
            "[{:<.19}]  {:>10}[rec]",
            time_string(self.last_timestamp),
            format_number(self.loop_count),
        );

        let on_tick = if self.on_tick_count != 0 {
            format!("  {:>8}[tk]", format_number(self.on_tick_count))
        } else {
            ",  **** [tk]".to_string()
        };

        let on_clock = if self.on_clock_count != 0 {
            format!("  {:>8}[cl]", format_number(self.on_clock_count))
        } else {
            ",  **** [cl]".to_string()
        };

        let on_update = if self.on_update_count != 0 {
            format!("  {:>6}[up]", format_number(self.on_update_count))
        } else {
            ",  **** [up]".to_string()
        };

        let remain_time = if 0 < remain_time {
            format!("  remain={:>4}[S]", remain_time / 1_000_000)
        } else {
            "".to_string()
        };

        format!(
            "{}{}{}{}{}",
            time, on_tick, on_clock, on_update, remain_time
        )
    }

    fn archive_status(&self, market: &Bound<PyAny>) -> String {
        let obj = market.getattr("archive_info").unwrap();
        let (start_time, end_time): (MicroSec, MicroSec) = obj.extract().unwrap();

        let s = format!(
            "[{} => {}]",
            date_time_string(start_time),
            date_time_string(end_time),
        );

        s
    }

    pub fn on_message(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
        message: &MarketMessage,
        interval_sec: i64,
    ) -> anyhow::Result<()> {
        let _config = self.config.clone();
        let simulated = matches!(message, MarketMessage::Trade(_)) && self.execute_mode != ExecuteMode::Real;
        if simulated {
            self.settle_orders(py, agent, py_session)?; // sent in the last on_update
        }

        // on clockはSession更新前に呼ぶ
        // こうすることでsession.curent_timestampより先の値でon_clockが呼ばれる.
        // これは、on_clockが呼ばれた時点で、ohlcの更新が終わっていることを保証するため.
        if self.has_on_clock && interval_sec != 0 {
            if let MarketMessage::Trade(trade) = message {
                let new_clock = FLOOR_SEC(trade.time, interval_sec);

                if self.current_clock == 0 {
                    self.current_clock = new_clock;
                } else if self.current_clock < new_clock {
                    self.current_clock = new_clock;

                    self.call_agent_on_clock(py, agent, py_session, new_clock)?;
                    if simulated {
                        self.settle_orders(py, agent, py_session)?;
                    }
                }
            }
        }

        // on_clockの後にsessionを更新する。
        let mut session = py_session.borrow_mut(*py);
        let new_orders = self.update_session(&mut session, message);
        self.last_timestamp = session.get_timestamp();
        drop(session);

        match message {
            MarketMessage::Trade(trade) => {
                if self.has_on_tick {
                    self.last_timestamp = trade.time;
                    if let Err(e) = self.call_agent_on_tick(py, agent, py_session, trade) {
                        if simulated {
                            py_session.borrow_mut(*py).book_orders(&new_orders, false, self.has_account_update);
                        }
                        return Err(e.into());
                    }
                }
            }
            MarketMessage::Fee(_) => {}
            MarketMessage::Order(_) => {
                if self.has_on_update {
                    for order in &new_orders {
                        self.call_agent_on_update(py, agent, py_session, order)?;
                    }
                }
            }
            MarketMessage::Account(account) => {
                // IN Real run, account message is from user stream.
                // AccountUpdateはFilledかPartiallyFilledのみ発生。
                if self.has_account_update {
                    self.call_agent_on_account_update(py, agent, py_session, account)?;
                }
            }
            _ => {
                log::warn!("Invalid message type: {:?}", message);
            }
        }

        // otherwise, account message is created from session for simulation.
        if simulated {
            self.tell_orders(py, agent, py_session, &new_orders, None)?;
            self.settle_orders(py, agent, py_session)?;
        }

        Ok(())
    }

    /// Apply the simulated orders that the agent just sent and tell it. Orders that it sends in
    /// `on_update` wait for the next call, of which there are only a few per trade. Otherwise an
    /// agent that answers every fill with an order would trade forever at one moment.
    fn settle_orders(&mut self, py: &Python, agent: &Bound<PyAny>, py_session: &Py<Session>) -> anyhow::Result<()> {
        let (events, changed) = py_session.borrow_mut(*py).settle_and_book();
        self.tell_orders(py, agent, py_session, &events, Some(changed))
    }

    /// Book simulated order events in the account and tell the agent. After an error of the agent
    /// the rest is booked without telling it: the position already includes every event.
    /// `booked`: the account has all of them already, and whether they changed it.
    fn tell_orders(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
        orders: &[Order],
        booked: Option<bool>,
    ) -> anyhow::Result<()> {
        let mut account_change = booked.unwrap_or(false);

        for (i, order) in orders.iter().enumerate() {
            if booked.is_none() {
                account_change |= self.update_psudo_account_by_order(py, py_session, order);
            }
            if self.has_on_update {
                if let Err(e) = self.call_agent_on_update(py, agent, py_session, order) {
                    let rest = if booked.is_some() { &[] } else { &orders[i + 1..] };
                    py_session.borrow_mut(*py).book_orders(rest, account_change, self.has_account_update);
                    return Err(e.into());
                }
            }
        }

        if account_change && self.has_account_update {
            self.call_agent_on_account_update_backtest(py, agent, py_session)?;
        }

        Ok(())
    }

    pub fn update_psudo_account_by_order(
        &mut self,
        py: &Python,
        py_session: &Py<Session>,
        order: &Order,
    ) -> bool {
        let mut session = py_session.borrow_mut(*py);

        session.update_psudo_account_by_order(order)
    }

    fn get_clock_interval(&mut self, py_session: &Py<Session>) -> Result<i64, PyErr> {
        Python::attach(|py| {
            let session = py_session.borrow_mut(py);
            let interval_sec = session.get_clock_interval_sec();

            Ok(interval_sec)
        })
    }

    fn is_session_initialized(&self, py_session: &Py<Session>) -> bool {
        Python::attach(|py| {
            let session = py_session.borrow_mut(py);
            session.is_initialized()
        })
    }

    fn call_agent_on_init(
        &mut self,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
    ) -> anyhow::Result<()> {
        if !self.has_on_init {
            return Ok(());
        }

        let result = 
        Python::attach(|py| -> PyResult<()> {
            let session = py_session.borrow_mut(py);
            agent.call_method1("on_init", (session,))?;
            Ok(())
        });
    
        if result.is_ok() {
            return Ok(());
        }
         
        Err(anyhow::Error::new(result.unwrap_err()))
    }

    fn call_agent_on_tick(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
        trade: &Trade,
    ) -> Result<(), PyErr> {
        let session = py_session.borrow_mut(*py);
        let price = trade.price.to_f64().unwrap();
        let size = trade.size.to_f64().unwrap();

        agent.call_method1("on_tick", (session, trade.order_side, price, size))?;
        self.on_tick_count += 1;
        Ok(())
    }

    fn call_agent_on_update(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
        order: &Order,
    ) -> Result<(), PyErr> {
        let session = py_session.borrow_mut(*py);
        let py_order = Py::new(*py, order.clone()).unwrap();

        agent.call_method1("on_update", (session, py_order))?;
        self.on_update_count += 1;

        Ok(())
    }

    fn call_agent_on_clock(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
        clock: MicroSec,
    ) -> Result<(), PyErr> {
        let mut session = py_session.borrow_mut(*py);

        session.set_current_clock(self.current_clock);

        agent.call_method1("on_clock", (session, clock))?;
        self.on_clock_count += 1;

        Ok(())
    }

    fn call_agent_on_account_update(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
        account: &AccountCoins,
    ) -> Result<(), PyErr> {
        let mut session = py_session.borrow_mut(*py);

        let account_pair = account.extract_pair(&self.config);

        if session.log_account(&account_pair).is_err() {
            log::error!("call_agent_on_account_update: log_account failed");
        }

        log::debug!("call_agent_on_account_update: {:?}", account_pair);
        let py_account = Py::new(*py, account.clone()).unwrap();

        agent.call_method1("on_account_update", (session, py_account))?;
        self.on_account_update_count += 1;

        Ok(())
    }

    /// When backtest, the account infomation is from session.
    fn call_agent_on_account_update_backtest(
        &mut self,
        py: &Python,
        agent: &Bound<PyAny>,
        py_session: &Py<Session>,
    ) -> Result<(), PyErr> {
        let mut session = py_session.borrow_mut(*py);
        let account = session.get_account();

        let account_pair = account.extract_pair(&self.config);

        if session.log_account(&account_pair).is_err() {
            log::error!("call_agent_on_account_update_dummy: log_account failed");
        }
        log::debug!("call_agent_on_account_update_dummy: {:?}", account);

        let py_account = Py::new(*py, account).unwrap();

        agent.call_method1("on_account_update", (session, py_account))?;
        self.on_account_update_count += 1;

        Ok(())
    }

    pub fn open_backtest_receiver(
        market: &Bound<PyAny>,
        time_from: MicroSec,
        time_to: MicroSec,
    ) -> anyhow::Result<(MicroSec, MicroSec, Receiver<MarketMessage>)> {
        let stream = market.call_method1("open_backtest_channel", (time_from, time_to))?;
        let (start_time, end_time, stream) =
            stream.extract::<(MicroSec, MicroSec, MarketStream)>()?;

        Ok((start_time, end_time, stream.reciver))
    }
}


#[cfg(test)]
mod mode_tests;

#[cfg(test)]
mod proxy_tests;
