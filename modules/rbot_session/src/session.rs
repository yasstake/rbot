// Copyright(c) 2022-2025. yasstake. All rights reserved.

mod lifecycle;
mod journal;
mod performance;
mod recovery;
mod simulation;
pub(crate) use simulation::Simulation;
use std::sync::Mutex;
use std::{collections::VecDeque, sync::Arc};

use pyo3::{pyclass, pymethods, PyAny, Python};

use pyo3_polars::PyDataFrame;
use rbot_lib::common::{short_time_string, write_agent_messsage, get_agent_message, FLOOR_SEC};
use rbot_server::get_rest_orderbook;
use rust_decimal::{prelude::ToPrimitive, Decimal};
use rust_decimal_macros::dec;

use super::{Logger, OrderList};
use pyo3::prelude::*;
use rbot_lib::{
    common::{
        date_string, get_orderbook, hour_string, min_string, time_string, AccountCoins,
        AccountPair, MarketConfig, MarketMessage, MicroSec, Order, OrderBookList, OrderSide,
        OrderStatus, OrderType, Trade, NOW, SEC
    },
    db::TradeDataFrame,
};

use anyhow::anyhow;

#[derive(Debug, Clone, PartialEq)]
#[pyclass(eq, eq_int, from_py_object)]
pub enum ExecuteMode {
    Real,
    BackTest,
    Dry,
}

#[pymethods]
impl ExecuteMode {
    #[new]
    pub fn new(mode: &str) -> Self {
        let mode = mode.to_uppercase();

        match mode.as_str() {
            "REAL" => ExecuteMode::Real,
            "DUMMY" => ExecuteMode::BackTest,
            "DRY" => ExecuteMode::Dry,
            _ => ExecuteMode::BackTest,
        }
    }

    pub fn __str__(&self) -> String {
        match self {
            ExecuteMode::Real => "Real",
            ExecuteMode::BackTest => "Dummy",
            ExecuteMode::Dry => "Dry",
        }
        .to_string()
    }
}

#[pyclass(name = "Session")]
#[derive(Debug)]
pub struct Session {
    production: bool,

    session_id: String,

    execute_mode: ExecuteMode,
    recovery: recovery::Recovery,
    lifecycle: lifecycle::Lifecycle,
    local_order_ids: std::collections::HashMap<String, String>,
    buy_orders: OrderList,
    sell_orders: OrderList,
    real_account: AccountCoins,
    psudo_account: AccountCoins,
    exchange: Py<PyAny>,
    live_market: Option<Py<PyAny>>,
    current_timestamp: MicroSec,
    current_clock_time: MicroSec,
    last_trade_time: MicroSec,
    simulation: Option<Simulation>,
    /// Set while `on_clock` of a live multi-market run is called.
    clock_view: Option<MicroSec>,
    /// Whether market data arrives. None if this run does not track it.
    stream_ready: Option<bool>,
    pub session_name: String,
    order_number: i64,
    transaction_number: i64,

    psudo_position: Decimal,
    average_price: Decimal,
    #[pyo3(get)]
    pub profit: Decimal,
    #[pyo3(get)]
    pub total_profit: Decimal,

    #[pyo3(get)]
    pub fees_by_currency: std::collections::BTreeMap<String, Decimal>,
    home_sum: Decimal,
    foreign_sum: Decimal,
    free_home_sum: Decimal,
    free_foreign_sum: Decimal,
    lock_home_sum: Decimal,
    lock_foreign_sum: Decimal,

    log_id: i64,

    clock_interval_sec: i64,

    ask_edge: Decimal,
    bid_edge: Decimal,

    trade_category: String,
    market_config: MarketConfig,

    dummy_q: Mutex<VecDeque<Vec<Order>>>,

    client_mode: bool,
    /// The `start_proxy` that sent the last trade of this session, 0 before the first.
    pub(crate) relay_source: u64,

    market_buy_count: i64,
    market_sell_count: i64,
    limit_buy_count: i64,
    limit_sell_count: i64,
    pub(crate) fill_count: i64,
    performance: performance::Performance,

    pub(crate) log: Logger,
}

#[pymethods]
impl Session {
    #[getter]
    pub fn get_catalog_version(&self) -> &'static str {
        rbot_lib::common::catalog_version()
    }

    #[new]
    #[pyo3(signature = (exchange, market, execute_mode, client_mode=false, session_name=None, log_memory=true))]
    pub fn new(
        exchange: &Bound<PyAny>,
        market: &Bound<PyAny>,
        execute_mode: ExecuteMode,
        client_mode: bool,
        session_name: Option<&str>,
        log_memory: bool,
    ) -> PyResult<Self> {
        log::info!("Session::new: exchange={:?}, market={:?}, execute_mode={:?}, client_mode={:?}, session_name={:?}, log_memory={:?}", exchange, market, execute_mode, client_mode, session_name, log_memory);

        let session_name = match session_name {
            Some(name) => name.to_string(),
            None if execute_mode == ExecuteMode::Real => "default".to_owned(),
            None => {
                let now = NOW();
                format!(
                    "{}T{}{}",
                    date_string(now),
                    hour_string(now),
                    min_string(now)
                )
                .to_string()
            }
        };

        let live_market = if execute_mode == ExecuteMode::Real {
            rbot_lib::common::refuse_if_public_only("Real session")?;
            Self::require_streams(exchange, market)?;
            Some(market.clone().unbind())
        } else {
            None
        };
        let production = exchange.getattr("production")?.extract::<bool>()?;
        let config = market.getattr("config")?.extract::<MarketConfig>()?;
        let stream_ready = (execute_mode == ExecuteMode::BackTest).then_some(true);

        let category = config.trade_category.clone();
        let now_time = NOW();

        let mut session = Self {
            production,
            session_id: Self::int_to_base64(now_time),
            execute_mode,
            recovery: Default::default(),
            lifecycle: Default::default(),
            local_order_ids: Default::default(),
            buy_orders: OrderList::new(OrderSide::Buy),
            sell_orders: OrderList::new(OrderSide::Sell),
            real_account: AccountCoins::default(),
            psudo_account: AccountCoins::default(),
            exchange: exchange.extract()?,
            live_market,
            current_timestamp: 0,
            current_clock_time: 0,
            last_trade_time: 0,
            simulation: None,
            clock_view: None,
            stream_ready,
            session_name,
            order_number: 0,
            transaction_number: 0,

            psudo_position: dec![0.0],
            average_price: dec![0.0],
            profit: dec![0.0],
            total_profit: dec![0.0],

            fees_by_currency: Default::default(),
            home_sum: dec![0.0],
            foreign_sum: dec![0.0],
            free_home_sum: dec![0.0],
            free_foreign_sum: dec![0.0],
            lock_home_sum: dec![0.0],
            lock_foreign_sum: dec![0.0],

            log_id: 0,

            clock_interval_sec: 0,

            ask_edge: dec![0.0],
            bid_edge: dec![0.0],

            trade_category: category,
            market_config: config,

            dummy_q: Mutex::new(VecDeque::new()),

            market_buy_count: 0,
            market_sell_count: 0,
            limit_buy_count: 0,
            limit_sell_count: 0,
            fill_count: 0,
            performance: Default::default(),
        
            client_mode,
            relay_source: 0,

            log: Logger::new(log_memory),
        };

        if session.execute_mode == ExecuteMode::Real {
            session.start_recovery()?;
            if let Err(e) = session.load_order_list() {
                if !session.has_unresolved() {
                    return Err(e);
                }
                log::warn!("Open order lookup failed; checking saved order IDs individually");
            }
            session.verify_startup(exchange.py())?;
        }
        Ok(session)
    }

    #[pyo3(signature = (interval, count, market=None))]
    pub fn ohlcv(
        &mut self,
        interval: i64,
        count: i64,
        market: Option<&MarketConfig>,
    ) -> anyhow::Result<PyDataFrame> {
        let (time_from, time_to) = self.bar_range(interval, count)?;

        let df = {
            log::debug!(
                "ohlcv: time_from={}, time_to={}, interval={}",
                time_from,
                time_to,
                interval
            );

            let db = self.get_db(market)?;
            let mut lock = db.lock().map_err(|_| anyhow::anyhow!("db lock poisoned"))?;
            lock.py_ohlcv_polars(time_from, time_to, interval)?
        };

        Ok(df)
    }

    #[pyo3(signature = (interval, count, market=None))]
    pub fn ohlcvv(
        &mut self,
        interval: i64,
        count: i64,
        market: Option<&MarketConfig>,
    ) -> anyhow::Result<PyDataFrame> {
        let (time_from, time_to) = self.bar_range(interval, count)?;

        let df = {
            log::debug!(
                "ohlcv: time_from={}, time_to={}, interval={}",
                time_from,
                time_to,
                interval
            );

            let db = self.get_db(market)?;
            let mut lock = db.lock().map_err(|_| anyhow::anyhow!("db lock poisoned"))?;
            lock.py_ohlcvv_polars(time_from, time_to, interval)?
        };

        Ok(df)
    }

    pub fn vap(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        price_unit: i64,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db(None).unwrap();
        let mut lock = db.lock().unwrap();

        // Never show an agent trades it has not reached yet. 0 means the latest.
        let now = self.view_time();
        let hide_future = self.execute_mode == ExecuteMode::BackTest || self.simulation.is_some();
        let end_time = if hide_future && (end_time == 0 || now < end_time) {
            now
        } else {
            end_time
        };
        let vap = lock.vap(start_time, end_time, price_unit)?;

        Ok(PyDataFrame(vap))
    }

    #[getter]
    pub fn get_timestamp(&self) -> MicroSec {
        self.clock_view.unwrap_or(self.current_timestamp)
    }

    /// Time of the last trade of this market. In `back_test_multi` the session clock
    /// also moves with the other markets, so this can be older than `timestamp`.
    /// In `dry_run_multi` this is the time given by the exchange.
    #[getter]
    pub fn get_last_trade_time(&self) -> MicroSec {
        self.last_trade_time
    }

    /// Seconds since the last trade of this market.
    #[getter]
    pub fn get_price_age_sec(&self) -> f64 {
        (self.calc_log_timestamp() - self.last_trade_time) as f64 / 1e6
    }

    /// False while the market data of this market is disconnected. New orders are refused then.
    /// Always True in a back test. None in `dry_run` and `real_run`, which do not track it here:
    /// use `market.market_stream_ready`.
    #[getter]
    pub fn get_stream_ready(&self) -> Option<bool> {
        self.stream_ready
    }

    #[setter]
    pub fn set_current_clock(&mut self, timestamp: MicroSec) {
        self.reach(timestamp);
        self.current_clock_time = timestamp;
    }

    #[getter]
    pub fn get_board(&self) -> anyhow::Result<(PyDataFrame, PyDataFrame)> {
        self.select_board(None)
    }

    #[pyo3(signature = (market_config=None))]
    pub fn select_board(
        &self,
        market_config: Option<&MarketConfig>,
    ) -> anyhow::Result<(PyDataFrame, PyDataFrame)> {
        let board_config = if let Some(config) = market_config {
            config
        } else {
            &self.market_config
        };

        let orderbook = if self.client_mode {
            self.relayed_board(board_config)?
        } else {
            let path = OrderBookList::make_path(board_config);
            get_orderbook(&path)?
        };

        let (bids, asks) = orderbook.get_board()?;

        Ok((PyDataFrame(bids), PyDataFrame(asks)))
    }

    #[getter]
    pub fn get_execute_mode(&self) -> String {
        self.execute_mode.__str__()
    }

    // order information
    #[getter]
    pub fn get_buy_orders(&self) -> Vec<Order> {
        self.buy_orders.get()
    }

    #[getter]
    pub fn get_buy_order_amount(&self) -> f64 {
        self.buy_orders.remain_size().to_f64().unwrap()
    }

    #[getter]
    pub fn get_sell_orders(&self) -> Vec<Order> {
        self.sell_orders.get()
    }

    #[getter]
    pub fn get_sell_order_amount(&self) -> f64 {
        self.sell_orders.remain_size().to_f64().unwrap()
    }

    #[getter]
    pub fn get_commission_home(&self) -> f64 {
        self.fees_by_currency.get(&self.market_config.home_currency).and_then(|v| v.to_f64()).unwrap_or_default()
    }

    #[getter]
    pub fn commission_foreign(&self) -> f64 {
        self.fees_by_currency.get(&self.market_config.foreign_currency).and_then(|v| v.to_f64()).unwrap_or_default()
    }
    #[getter]
    pub fn home_change(&self) -> f64 {
        self.home_sum.to_f64().unwrap()
    }

    #[getter]
    pub fn foreign_change(&self) -> f64 {
        self.foreign_sum.to_f64().unwrap()
    }

    #[getter]
    pub fn free_home_change(&self) -> f64 {
        self.free_home_sum.to_f64().unwrap()
    }

    #[getter]
    pub fn free_foreign_change(&self) -> f64 {
        self.free_foreign_sum.to_f64().unwrap()
    }

    #[getter]
    pub fn lock_home_change(&self) -> f64 {
        self.lock_home_sum.to_f64().unwrap()
    }

    #[getter]
    pub fn lock_foreign_change(&self) -> f64 {
        self.lock_foreign_sum.to_f64().unwrap()
    }

    #[getter]
    pub fn get_last_price(&self) -> (f64, f64) {
        (
            self.bid_edge.to_f64().unwrap(),
            self.ask_edge.to_f64().unwrap(),
        )
    }

    #[getter]
    pub fn get_position(&self) -> f64 {
        self.psudo_position.to_f64().unwrap()
    }

    #[getter]
    pub fn get_psudo_account(&self) -> AccountCoins {
        self.psudo_account.clone()
    }

    #[getter]
    pub fn get_real_account(&self) -> AccountCoins {
        self.real_account.clone()
    }

    #[getter]
    pub fn get_account(&self) -> AccountCoins {
        match self.execute_mode {
            ExecuteMode::Real => self.real_account.clone(),
            ExecuteMode::BackTest => self.psudo_account.clone(),
            ExecuteMode::Dry => self.psudo_account.clone(),
        }
    }

    #[getter]
    pub fn get_log(&self) -> Logger {
        self.log.clone()
    }

    /// What ran, see `Logger.run_info`. Reads faster than `log.run_info`, which copies the log.
    #[getter]
    pub fn get_run_info<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.log.get_run_info(py)
    }

    pub fn log_indicator(&mut self, name: String, value: f64) {
        let timestamp = self.calc_log_timestamp();

        let r = self
            .log
            .log_indicator(timestamp, &name, value, None, None, None, None);
        if r.is_err() {
            log::error!("log_indicator error: {:?}", r);
        }
    }

    /// Returns true if at least one expired order received a cancellation acknowledgement.
    /// Open orders are removed only when the corresponding order update arrives.
    pub fn expire_order(&mut self, ttl_sec: i64) -> bool {
        let expire_time = self.current_timestamp - SEC(ttl_sec);
        let mut expired = self.buy_orders.get_old_orders(expire_time);
        expired.extend(self.sell_orders.get_old_orders(expire_time));

        let mut accepted = false;
        for order in expired {
            let id = &order.order_id;
            if self.execute_mode == ExecuteMode::Real && self.cancel_in_flight(id) {
                continue;
            }
            Python::attach(|py| {
                let result = if self.execute_mode == ExecuteMode::Real {
                    self.request_real_cancel(py, id)
                } else {
                    self.dummy_cancel_order(id)
                };
                let result = result.and_then(|reply| Ok(reply.extract::<Order>(py)?));
                match result {
                    Ok(reply) if reply.order_id == *id && reply.status == OrderStatus::Canceled => {
                        accepted = true;
                        log::debug!("Cancellation acknowledged for {id}");
                    }
                    Ok(reply) => log::warn!(
                        "Cancellation unconfirmed for {id}: received {} with status {:?}",
                        reply.order_id, reply.status
                    ),
                    Err(err) if err.is_instance_of::<pyo3::exceptions::PyTimeoutError>(py) => {
                        log::warn!("Cancellation outcome unknown for {id}: timeout");
                    }
                    Err(err) => log::warn!("Cancellation failed for {id}: {err}"),
                }
            });
        }
        accepted
    }

    pub fn cancel_order(&mut self, order_id: &str) -> PyResult<Py<PyAny>> {
        if self.execute_mode == ExecuteMode::Real {
            self.real_cancel_order(order_id)
        } else {
            self.dummy_cancel_order(order_id)
        }
    }

    /// Preserve the Python API's None result on exchange errors.
    pub fn real_cancel_order(&mut self, order_id: &str) -> PyResult<Py<PyAny>> {
        Python::attach(|py| {
            self.request_real_cancel(py, order_id).or_else(|_| Ok(py.None()))
        })
    }

    pub fn dummy_cancel_order(&mut self, order_id: &str) -> PyResult<Py<PyAny>> {
        Python::attach(|py| {
            let mut order_to_cancel: Order =
                if let Some(order) = self.buy_orders.get_item_by_id(order_id) {
                    order
                } else if let Some(order) = self.sell_orders.get_item_by_id(order_id) {
                    order
                } else if let Some(order) = self.simulation.as_ref().and_then(|sim| {
                    sim.waiting().find(|o| o.order_id == order_id && o.status != OrderStatus::Canceled)
                }) {
                    order.clone()
                } else if let Some(order) = self.dummy_q.get_mut().unwrap().iter().flatten()
                    .find(|o| o.order_id == order_id && o.status == OrderStatus::New) {
                    order.clone() // sent in the same callback
                } else {
                    log::error!("dummy_cancel_order: order not found: {}", order_id);
                    return Ok(Python::None(py));
                };

            order_to_cancel.status = OrderStatus::Canceled;
            order_to_cancel.update_time = self.current_timestamp;

            self.push_dummy_q(&vec![order_to_cancel.clone()]);

            Ok(Py::new(py, order_to_cancel)?.into_any())
        })
    }
    
    pub fn market_order(&mut self, side: String, size: Decimal) -> Result<Vec<Order>, PyErr> {
        let buy = OrderSide::from(&side) == OrderSide::Buy;
        let orders = match self.execute_mode {
            ExecuteMode::Real => self.real_market_order(side, size),
            ExecuteMode::BackTest => self.dummy_market_order(side, size),
            ExecuteMode::Dry if self.simulation.is_some() => self.dummy_market_order(side, size),
            ExecuteMode::Dry => self.dry_market_order(side, size),
        }?;
        if buy {
            self.market_buy_count += 1;
        } else {
            self.market_sell_count += 1;
        }
        Ok(orders)
    }

    pub fn real_market_order(&mut self, side: String, size: Decimal) -> Result<Vec<Order>, PyErr> {
        self.submit_real(side, None, size)
    }

    pub fn calc_dummy_execute_price_by_slip(&mut self, side: OrderSide) -> Decimal {
        // 板がないので、最後の約定価格＋スリッページで約定したことにする（オーダーは分割されないと想定）
        if self.execute_mode != ExecuteMode::BackTest && self.simulation.is_none() {
            log::error!(
                "calc_dummy_execute_price: dummy_execute_price should be used in BackTest mode, current mode= {:?}",
                self.execute_mode
            );
            return dec![0.0];
        }

        

        if side == OrderSide::Buy {
            self.ask_edge + self.market_config.market_order_price_slip
        } else {
            self.bid_edge - self.market_config.market_order_price_slip
        }
    }

    pub fn dry_market_order(&mut self, side: String, size: Decimal) -> Result<Vec<Order>, PyErr> {

        let order_side = OrderSide::from(&side);
        self.market_config.check_size(order_side, size)
            .map_err(|e| rbot_lib::common::OrderValidationError::new_err(e.to_string()))?;
        let mut orderbook = if self.client_mode {
            self.relayed_board(&self.market_config)?
        } else {
            let path = OrderBookList::make_path(&self.market_config);
            get_orderbook(&path)?
        };

        if self.market_config.min_cost.unwrap_or_default() != Decimal::ZERO {
            let price = orderbook.market_reference_price(order_side, None)?;
            self.market_config.check_cost(price, size)
                .map_err(|e| rbot_lib::common::OrderValidationError::new_err(e.to_string()))?;
        }
        let local_id = self.new_order_id();
        let transaction_id = self.dummy_transaction_id();
        let order = orderbook.dry_market_order(
            self.current_timestamp,
            &local_id.clone(),
            &local_id.clone(),
            &self.market_config.unified_symbol,
            order_side,
            size,
            &transaction_id,
        )?;

        self.push_dummy_q(&order.clone());

        Ok(order)
    }

    pub fn dummy_market_order(&mut self, side: String, size: Decimal) -> Result<Vec<Order>, PyErr> {

        let order_side = OrderSide::from(&side);
        let edge = if order_side == OrderSide::Buy { self.ask_edge } else { self.bid_edge };
        if edge <= Decimal::ZERO {
            return Err(rbot_lib::common::OrderValidationError::new_err("no reference price: no trade of this side yet"));
        }
        let execute_price = self.calc_dummy_execute_price_by_slip(order_side);
        self.check_fill_price(execute_price).map_err(rbot_lib::common::OrderValidationError::new_err)?;
        self.market_config.validate_market_order(&side, size, execute_price)?;
        self.check_feed()?;
        let local_id = self.new_order_id();

        let mut order = Order::new(
            &self.trade_category,
            &self.market_config.unified_symbol,
            self.calc_log_timestamp(),
            &local_id,
            &local_id,
            order_side,
            OrderType::Market,
            OrderStatus::Filled,
            dec![0.0],
            size,
        );

        if self.delays_fills() {
            order.status = OrderStatus::New;
            order.update_time = self.current_timestamp;
            self.send_simulated(order.clone());
            return Ok(vec![order]);
        }

        order.transaction_id = self.dummy_transaction_id();
        order.update_time = self.current_timestamp;
        order.is_maker = false;

        order.execute_size = size;
        order.remain_size = dec![0.0];
        order.execute_price = execute_price;
        order.quote_vol = order.execute_price * order.execute_size;

        let orders = vec![order];
        self.push_dummy_q(&orders);

        Ok(orders)
    }

    pub fn limit_order(
        &mut self,
        side: String,
        price: Decimal,
        size: Decimal,
    ) -> Result<Vec<Order>, PyErr> {
        let buy = OrderSide::from(&side) == OrderSide::Buy;
        let orders = match self.execute_mode {
            ExecuteMode::Real => self.real_limit_order(side, price, size),
            ExecuteMode::BackTest | ExecuteMode::Dry => self.dummy_limit_order(side, price, size),
        }?;
        if buy {
            self.limit_buy_count += 1;
        } else {
            self.limit_sell_count += 1;
        }
        Ok(orders)
    }

    pub fn real_limit_order(
        &mut self,
        side: String,
        price: Decimal,
        size: Decimal,
    ) -> Result<Vec<Order>, PyErr> {
        self.submit_real(side, Some(price), size)
    }

    #[getter]
    pub fn get_pending_order_ids(&self) -> Vec<String> { self.pending_ids() }

    #[getter]
    pub fn get_pending_cancel_ids(&self) -> Vec<String> { self.cancel_ids() }

    #[getter]
    pub fn get_order_recovery(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.recovery_report(py)
    }

    #[pyo3(signature = (order_id, action, evidence, *, exchange_id=None))]
    pub fn resolve_pending_order(
        &mut self, py: Python<'_>, order_id: &str, action: &str, evidence: &str,
        exchange_id: Option<&str>,
    ) -> PyResult<()> {
        self.resolve_manually(py, order_id, action, evidence, exchange_id)
    }

    pub fn reconcile_orders(&mut self, py: Python<'_>) -> PyResult<Vec<Order>> {
        self.reconcile_pending(py, None)
    }

    pub fn dummy_limit_order(
        &mut self,
        side: String,
        price: Decimal,
        size: Decimal,
    ) -> Result<Vec<Order>, PyErr> {
        self.market_config.validate_limit_order(&side, price, size)?;
        self.check_feed()?;
        let local_id = self.new_order_id();

        let order_side = OrderSide::from(&side);

        log::debug!(
            "dummuy_limit_order: side={:?}, size={}, price={}",
            side,
            size,
            price
        );

        let mut order = Order::new(
            &self.trade_category,
            &self.market_config.unified_symbol,
            self.calc_log_timestamp(),
            &local_id,
            &local_id,
            order_side,
            OrderType::Limit,
            OrderStatus::New,
            price,
            size,
        );

        order.is_maker = true;

        self.push_dummy_q(&vec![order.clone()]);

        Ok(vec![order])
    }

    pub fn update_psudo_account_by_order(&mut self, order: &Order) -> bool {
        self.psudo_account.apply_order(&self.market_config, order);

        order.status == OrderStatus::Filled || order.status == OrderStatus::PartiallyFilled
    }

    pub fn print(&mut self, m: &str) {
        let message = format!("[{}] {}", short_time_string(self.current_timestamp), m);
        write_agent_messsage(&message);
    }

    #[getter]
    pub fn get_message(&mut self) -> Vec<String> {
        get_agent_message()
    }

    #[getter]
    pub fn get_limit_buy_count(&self) -> i64 {
        self.limit_buy_count
    }

    #[getter]
    pub fn get_limit_sell_count(&self) -> i64 {
        self.limit_sell_count
    }

    #[getter]
    pub fn get_market_buy_count(&self) -> i64 {
        self.market_buy_count
    }

    #[getter] 
    pub fn get_market_sell_count(&self) -> i64 {
        self.market_sell_count
    }

    #[getter]
    pub fn get_clock_interval_sec(&self) -> i64 {
        self.clock_interval_sec
    }

    #[setter]
    pub fn set_clock_interval_sec(&mut self, interval: i64) {
        self.clock_interval_sec = interval;
    }

    #[getter]
    pub fn get_dummy_q(&self) -> Vec<Vec<Order>> {
        let q = self.dummy_q.lock().unwrap();
        let waiting = self.simulation.iter().flat_map(|s| s.waiting());
        q.iter().cloned().chain(waiting.map(|order| vec![order.clone()])).collect()
    }

    pub fn __str__(&self) -> String {
        self.__repr__()
    }

    pub fn __repr__(&self) -> String {
        let mut json = "{".to_string();

        json += &format!("\"timestamp\":{},", self.current_timestamp);
        json += &format!(
            "\"timestamp_str\": {},\n",
            time_string(self.current_timestamp)
        );

        // let (last_sell_price, last_buy_price) = self.get_last_price();

        json += "\"orders\":";
        // order list
        json += "{\"buy\":";
        json += self.buy_orders.__repr__().as_str();
        json += ", \"sell\":";
        json += self.sell_orders.__repr__().as_str();
        json += "}, \n";

        // account information
        json += &format!("\"account\":{}, ", self.real_account.__repr__());

        json += &format!("\"psudo_account\":{},", self.psudo_account.__repr__());

        json += &format!("\"psudo_position\":{}", self.psudo_position);
        json += "}";
        json
    }
}

impl Session {
    /// The environment of another market is not checked, because only this one's is known.
    fn relayed_board(&self, config: &MarketConfig) -> anyhow::Result<rbot_lib::common::OrderBook> {
        let own = OrderBookList::make_path(config) == OrderBookList::make_path(&self.market_config);
        get_rest_orderbook(config, own.then_some(self.production), self.relay_source)
    }

    /// Period of the latest bars: trades before now, or before the clock in on_clock.
    /// When the clock fires, every trade before it was delivered, including the last one.
    fn bar_range(&self, interval: i64, count: i64) -> anyhow::Result<(MicroSec, MicroSec)> {
        if let Some(clock) = self.clock_view {
            return Ok((calc_ohlcv_start(clock, interval, count)?, clock));
        }
        let end = self.calc_log_timestamp();
        let last = if self.current_timestamp < end { self.current_timestamp + 1 } else { end };
        Ok((calc_ohlcv_start(last, interval, count)?, end))
    }

    fn wire_client_id<'a>(&self, py: Python<'_>, id: &'a str) -> PyResult<Option<&'a str>> {
        let exchange = self.exchange.bind(py);
        if exchange.hasattr("capabilities")? {
            let caps = exchange.call_method1("capabilities", (self.market_config.clone(),))?;
            if !caps.get_item("client_order_id")?.get_item("supported")?.extract::<bool>()? {
                return Ok(None);
            }
        }
        Ok(Some(id))
    }

    fn remember_local_ids(&mut self, orders: &mut [Order], id: &str) {
        for order in orders {
            self.market_config.normalize_order_symbol(order);
            if !order.order_id.is_empty() && order.symbol == self.market_config.unified_symbol
                && order.category == self.market_config.trade_category
            {
                self.local_order_ids.insert(order.order_id.clone(), id.to_owned());
                order.client_order_id = id.to_owned();
            }
        }
    }

    pub(crate) fn require_streams(exchange: &Bound<PyAny>, market: &Bound<PyAny>) -> PyResult<()> {
        for (object, property) in [(market, "market_stream_ready"), (exchange, "user_stream_ready")] {
            if !object.hasattr(property)? || !object.getattr(property)?.extract::<bool>()? {
                return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "Real mode requires confirmed subscriptions: {property} is not true"
                )));
            }
        }
        Ok(())
    }

    fn check_real_order_permission(&self, py: Python<'_>) -> PyResult<()> {
        rbot_lib::common::refuse_if_public_only("order")?;
        if self.execute_mode != ExecuteMode::Real
            || !self.exchange.getattr(py, "enable_order_with_my_own_risk")?.extract::<bool>(py)?
        {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Order feature is disabled: real orders require Real mode and explicit exchange permission",
            ));
        }
        Ok(())
    }

    pub fn get_db(
        &self,
        market_config: Option<&MarketConfig>,
    ) -> anyhow::Result<Arc<Mutex<TradeDataFrame>>> {
        if market_config.is_none() {
            return TradeDataFrame::get(&self.market_config, self.production);
        }

        let market_config = market_config.unwrap();

        TradeDataFrame::get(market_config, true) // always use production other than primary market.
    }

    pub fn is_initialized(&self)  -> bool {
        if self.current_timestamp == 0 {
            return false;
        }

        if self.ask_edge == dec![0.0] {
            return false;
        }

        if self.bid_edge == dec![0.0] {
            return false;
        }

        true
    }

    /// Message処理
    /// Dummyのときは、Tradeで約定情報を受け取り、約定キューに追加する。
    pub fn on_message(&mut self, message: &MarketMessage) -> Vec<Order> {
        let mut new_orders = vec![];

        match message {
            MarketMessage::Trade(trade) => {
                log::debug!("on_message: trade={:?}", trade);
                // Orders sent before this trade are in the market when it comes.
                let settled = self.settle_orders();
                self.reach(trade.time);
                new_orders = self.on_tick(trade);

                // ダミーモードの場合は約定キューからの処理が発生する。
                if !new_orders.is_empty() {
                    for order in new_orders.iter_mut() {
                        order.update_balance(&self.market_config);
                        self.on_order_update(order);
                    }
                }
                self.value_at(trade.price, trade.time);
                if !settled.is_empty() {
                    new_orders.splice(0..0, settled);
                }
                return new_orders;
            }
            MarketMessage::Fee(fee) => self.apply_trade_fee(fee),
            MarketMessage::Order(order) => {
                let mut order = order.clone();
                log::debug!("on_message: order={:?}", order);
                if self.on_order_update(&mut order) { new_orders.push(order); }
            }
            MarketMessage::Account(coins) => {
                log::debug!("on_message: account={:?}", coins);

                self.on_account_update(coins);
            }
            MarketMessage::Orderbook(orderbook) => {
                log::warn!("IGNORED MESSAGE: on_message: orderbook={:?}", orderbook);
            }
            MarketMessage::Message(message) => {
                log::warn!("IGNORED MESSAGE: on_message: message={:?}", message);
            }
            MarketMessage::Control(control) => {
                log::warn!("IGNORED MESSAGE: on_message: control={:?}", control);
            }
            MarketMessage::ErrorMessage(message) => {
                log::error!("on_message: error message={:?}", message);
            }
        }

        new_orders
    }

    pub fn log(&mut self, order: &Order) -> Result<(), std::io::Error> {
        let time = self.calc_log_timestamp();

        self.log.log_order(time, order)
    }

    pub fn open_log(&mut self, path: &str) -> Result<(), std::io::Error> {
        self.log.open_log(path)
    }

    pub fn log_account(&mut self, account: &AccountPair) -> Result<(), std::io::Error> {
        let time = self.calc_log_timestamp();

        self.log.log_account(time, account)
    }

    pub fn calc_log_timestamp(&self) -> MicroSec {
        if self.current_timestamp < self.current_clock_time {
            self.current_clock_time
        } else {
            self.current_timestamp
        }
    }
}

impl Session {
    /// 約定情報の処理
    fn on_tick(&mut self, tick: &Trade) -> Vec<Order> {
        // A live multi-market run already moved the clock to the local time.
        if self.execute_mode != ExecuteMode::Dry || self.simulation.is_none() {
            self.current_timestamp = tick.time;
        }
        self.last_trade_time = tick.time;

        if tick.order_side == OrderSide::Buy {
            self.ask_edge = tick.price;
            if self.ask_edge <= self.bid_edge {
                self.bid_edge = self.ask_edge - self.market_config.get_price_unit();
            }
        } else if tick.order_side == OrderSide::Sell {
            self.bid_edge = tick.price;
            if self.ask_edge <= self.bid_edge {
                self.ask_edge = self.bid_edge + self.market_config.get_price_unit();
            }
        }

        if self.execute_mode == ExecuteMode::BackTest || self.execute_mode == ExecuteMode::Dry {
            self.execute_dummuy_tick(tick)
        } else {
            vec![]
        }
    }

    pub fn on_account_update(&mut self, account: &AccountCoins) {
        self.real_account.update(account);

        let account_pair: AccountPair = self.real_account.extract_pair(&self.market_config);

        if self.log_account(&account_pair).is_err() {
            log::error!("log_account_status error");
        };
    }

    pub fn on_order_update(&mut self, order: &mut Order) -> bool {
        self.apply_order_event(order, false)
    }

    fn apply_order_event(&mut self, order: &mut Order, snapshot: bool) -> bool {
        self.market_config.normalize_order_symbol(order);
        let mut first_seen = false;
        if self.execute_mode == ExecuteMode::Real {
            if order.client_order_id.is_empty() {
                if let Some(id) = self.local_order_ids.get(&order.order_id) {
                    order.client_order_id = id.clone();
                }
            }
            if !order.client_order_id.starts_with(&format!("{}-", self.session_name)) {
                return false;
            }
            first_seen = !self.seen_order(&order.order_id);
            if !self.accept_real_event(order, snapshot) {
                return false;
            }
        } else if !order.is_my_order(&self.session_name) {
            return false;
        }

        self.begin_real_event();
        self.log_id += 1;
        order.log_id = self.log_id;
        // A terminal snapshot can include both a final fill and a release.
        if self.execute_mode == ExecuteMode::Real && order.status == OrderStatus::Canceled
            && order.execute_size > Decimal::ZERO {
            let mut release = order.clone();
            release.execute_size = Decimal::ZERO;
            release.update_balance(&self.market_config);
            order.status = OrderStatus::PartiallyFilled;
            order.update_balance(&self.market_config);
            self.update_psudo_position(order);
            order.status = OrderStatus::Canceled;
            order.free_home_change += release.free_home_change;
            order.free_foreign_change += release.free_foreign_change;
            order.lock_home_change += release.lock_home_change;
            order.lock_foreign_change += release.lock_foreign_change;
        } else {
            order.update_balance(&self.market_config);
            if first_seen && order.status == OrderStatus::PartiallyFilled && order.locks_funds {
                order.lock_remaining_on_first_sight();
            }
            self.update_psudo_position(order);
        }
        // A real cancel can report a last fill.
        if Decimal::ZERO < order.execute_size && (matches!(order.status, OrderStatus::Filled | OrderStatus::PartiallyFilled)
            || self.execute_mode == ExecuteMode::Real && order.status == OrderStatus::Canceled) {
            self.fill_count += 1;
        }
        self.value_real_event();
        self.sync_open(order);
        if self.checkpoint("order_event", &order.order_id).is_err() {
            return false;
        }

        if self.log(order).is_err() {
            log::error!("log order error{:?}", order);
        };
        true
    }

    fn record_fee(&mut self, asset: &str, amount: Decimal) {
        if !asset.is_empty() && !amount.is_zero() {
            *self.fees_by_currency.entry(asset.to_owned()).or_default() += amount;
        }
    }

    fn new_order_id(&mut self) -> String {
        self.order_number += 1;

        format!(
            "{}-{}{:04}",
            self.session_name, self.session_id, self.order_number
        )
    }

    fn load_order_list(&mut self) -> Result<(), PyErr> {
        // when dummy mode, order list is start with empty.
        if self.execute_mode == ExecuteMode::BackTest || self.execute_mode == ExecuteMode::Dry {
            return Ok(());
        }

        let config = self.market_config.clone();

        let r = Python::attach(|py| {
            let result = self
                .exchange
                .call_method1(py, "get_open_orders", (config.clone(),));

            match result {
                // if success update order list
                Ok(orderlist) => {
                    let orders: Vec<Order> = orderlist.extract(py)?;
                    log::debug!("OpenOrders {:?}", orderlist);

                    for mut order in orders {
                        config.normalize_order_symbol(&mut order);
                        if self.local_order_ids.contains_key(&order.order_id)
                            || self.pending_ids().contains(&order.client_order_id) {
                            self.apply_order_event(&mut order, true);
                            continue;
                        }
                        // Establish a baseline without replaying pre-session fills.
                        if order.client_order_id.starts_with(&format!("{}-", self.session_name))
                            && self.accept_real_event(&mut order, true) {
                            self.sync_open(&order);
                        }
                    }

                    Ok(())
                }
                Err(e) => {
                    log::error!("sync_orderlist error: {:?}", e);
                    Err(e)
                }
            }
        });

        r
    }

    // ポジションが変化したときは平均購入単価と仮想Profitを計算する。
    pub fn update_psudo_position(&mut self, order: &mut Order) {
        let mut open_position = dec![0.0];
        let mut close_position = dec![0.0];
        let mut profit = dec![0.0];

        if order.order_side == OrderSide::Buy {
            if order.status == OrderStatus::Filled || order.status == OrderStatus::PartiallyFilled {
                if dec![0.0] <= self.psudo_position {
                    self.open_position(order.execute_price, order.execute_size);
                    open_position = order.execute_size;
                } else {
                    (close_position, open_position, profit) =
                        self.close_position(order.execute_price, order.execute_size);
                }
            }
        } else if order.order_side == OrderSide::Sell {
            if order.status == OrderStatus::Filled || order.status == OrderStatus::PartiallyFilled {
                if dec![0.0] <= self.psudo_position {
                    (close_position, open_position, profit) =
                        self.close_position(order.execute_price, -order.execute_size);
                } else {
                    self.open_position(order.execute_price, -order.execute_size);
                    open_position = -order.execute_size;
                }
            }
        } else {
            log::error!("Unknown order side: {:?}", order.order_side)
        }

        // Cancellation updates can retain the previous fill's price and size.
        let fee = if !matches!(order.status, OrderStatus::Filled | OrderStatus::PartiallyFilled) {
            Decimal::ZERO
        } else if self.execute_mode == ExecuteMode::Real {
            // Bitbank reports fees separately. Never charge a simulated rate as well.
            if order.fee_detail.is_empty() {
                self.record_fee(&order.commission_asset, order.commission);
            } else {
                for (asset, amount) in &order.fee_detail {
                    self.record_fee(asset, *amount);
                }
            }
            order.commission_home + order.commission_foreign * order.execute_price
        } else if order.is_maker {
            order.execute_price * order.execute_size * self.market_config.maker_fee
        } else {
            order.execute_price * order.execute_size * self.market_config.taker_fee
        };

        let total_profit = profit - fee;

        order.open_position = open_position;
        order.close_position = close_position;
        order.position = self.psudo_position;
        order.fee = fee;
        order.profit = profit;
        order.total_profit = total_profit;

        self.profit += profit;
        self.total_profit += total_profit;
    }

    /// returns position change
    pub fn open_position(&mut self, price: Decimal, position: Decimal) {
        // A zero-size fill from a flat position would divide 0 by 0 (Decimal panics).
        if position.is_zero() {
            return;
        }
        let total_cost = (self.average_price * self.psudo_position) + (price * position);
        let total_size = self.psudo_position + position;

        self.average_price = total_cost / total_size;
        self.psudo_position += position;
    }

    /// retruns position change, and profit change
    pub fn close_position(
        &mut self,
        price: Decimal,
        position: Decimal,
    ) -> (Decimal, Decimal, Decimal) {
        // close_position, open_position, profit_change
        let close_position: Decimal;
        let mut open_position: Decimal = dec![0.0];

        let profit = if position.abs() <= self.psudo_position.abs() {
            close_position = -position;
            self.psudo_position -= close_position;

            let profit = (price * close_position) - (self.average_price * close_position);
            //self.profit += profit;

            profit
        } else {
            close_position = self.psudo_position;
            let new_position = close_position + position;

            // self.position += close_position;
            let profit = (price * close_position) - (self.average_price * close_position);
            //self.profit += profit;

            log::debug!(
                "close_position: close_pos={} / closed_pos={}",
                position,
                close_position
            );
            log::debug!(
                "close_position: old_pos={} / new_position={}",
                self.psudo_position,
                new_position
            );

            self.psudo_position = dec![0.0];
            self.average_price = dec![0.0];
            open_position = new_position;
            self.open_position(price, new_position);

            profit
        };

        (close_position, open_position, profit)
    }

    /*
    pub fn change_psudo_position(&mut self, price: Decimal, position_change: Decimal, home_change: Decimal) {
        // position and position_change have same sign, Open position
        if dec![0.0] <= self.position * position_change {
            self.open_position(price, position_change, home_change);
        }
        else {
            self.close_position(price, position_change, home_change);
        }
    }
    */

    fn push_dummy_q(&mut self, message: &Vec<Order>) {
        if self.delays_fills() {
            for order in message {
                self.send_simulated(order.clone());
            }
            return;
        }
        let mut orders = message.clone();
        let now = self.calc_log_timestamp();
        for order in &mut orders {
            order.update_time = now;
        }
        self.dummy_q.get_mut().unwrap().push_back(orders);
    }

    /// Apply the simulated orders sent since the last call, at the time they were sent. Does not
    /// need a trade: a quiet market must not keep an order from the position or the book. Returns
    /// the events that the agent has to be told. Orders with a latency are not in this queue.
    pub(crate) fn settle_orders(&mut self) -> Vec<Order> {
        let sent = std::mem::take(self.dummy_q.get_mut().unwrap());
        let mut events = Vec::new();
        for mut orders in sent {
            // A second cancel of the same order must not release its funds again.
            orders.retain(|o| o.status != OrderStatus::Canceled
                || self.buy_orders.get_item_by_id(&o.order_id).is_some()
                || self.sell_orders.get_item_by_id(&o.order_id).is_some());
            let Some(time) = orders.first().map(|o| o.update_time) else { continue };
            self.reach(time);
            self.update_dummy_orders(&mut orders);
            for order in &mut orders {
                order.update_time = time;
                self.on_order_update(order);
            }
            self.revalue_at(time);
            events.extend(orders);
        }
        events
    }

    /// At the end of a run: orders that the agent sent in its last `on_update`.
    pub(crate) fn settle_last_orders(&mut self, log_account: bool) {
        let events = self.settle_orders();
        self.book_orders(&events, false, log_account);
    }

    /// `settle_orders`, and the account too, so that `on_update` sees both with every order.
    /// Also returns whether the account changed: that is not in the log yet.
    pub(crate) fn settle_and_book(&mut self) -> (Vec<Order>, bool) {
        let events = self.settle_orders();
        let mut changed = false;
        for order in &events {
            changed |= self.update_psudo_account_by_order(order);
        }
        (events, changed)
    }

    /// Put events that are in the position into the account too, when the agent cannot be told.
    /// `changed`: the account has a change that is not in the log yet.
    pub(crate) fn book_orders(&mut self, events: &[Order], mut changed: bool, log_account: bool) {
        for order in events {
            changed |= self.update_psudo_account_by_order(order);
        }
        if changed && log_account {
            let account = self.get_account().extract_pair(&self.market_config);
            // Not an error of the run: it would hide the one of the agent.
            if let Err(e) = self.log_account(&account) {
                log::error!("could not log the account of '{}': {e}", self.market_config.unified_symbol);
            }
        }
    }

    fn dummy_transaction_id(&mut self) -> String {
        self.transaction_number += 1;
        format!("{}-{:04}", self.session_name, self.transaction_number)
    }

    /// update order balance information accroding to market config
    fn update_dummy_orders(&mut self, orders: &mut Vec<Order>) {
        for o in orders {
            o.update_time = self.current_timestamp;
            o.apply_simulated_fee(&self.market_config);
            o.update_balance(&self.market_config);
            // TODO: debug
            // self.update_psudo_position(o);

            if o.status == OrderStatus::Filled || o.status == OrderStatus::PartiallyFilled {
                o.transaction_id = self.dummy_transaction_id();
            }
        }
    }

    fn execute_dummuy_tick(&mut self, tick: &Trade) -> Vec<Order> {
        if self.delays_fills() {
            return self.execute_simulated_tick(tick);
        }

        // consume order
        if tick.order_side == OrderSide::Buy {
            let mut os = self.sell_orders.consume_trade(tick);
            self.update_dummy_orders(&mut os);
            log::debug!("consume_trade Buy: {:?}, {:?}", tick, os);

            os
        } else if tick.order_side == OrderSide::Sell {
            let mut os = self.buy_orders.consume_trade(tick);
            self.update_dummy_orders(&mut os);
            log::debug!("consume_trade Sell: {:?}, {:?}", tick, os);

            os
        } else {
            log::error!("Unknown order side: {:?}", tick.order_side);
            vec![]
        }
    }

    // base 64 generated by co pilot!!
    pub fn int_to_base64(num: i64) -> String {
        // Work on the magnitude so a negative input cannot hit the panic below.
        let mut num = num.unsigned_abs();
        let mut result = String::new();

        loop {
            let r = num % 64;
            num /= 64;

            let c = match r {
                0..=25 => (r + 65) as u8 as char,
                26..=51 => (r + 71) as u8 as char,
                52..=61 => (r - 4) as u8 as char,
                62 => '-',
                63 => '_',
                _ => unreachable!("r < 64"),
            };

            result.push(c);

            if num == 0 {
                break;
            }
        }

        result
    }
}

pub fn calc_ohlcv_start(
    ohlcv_end_time: MicroSec,
    window_sec: i64,
    nbar: i64,
) -> anyhow::Result<MicroSec> {
    //        log::debug("time={} ({})", time_string(last_time), last_time);
    if nbar < 1 {
        return Err(anyhow!("nbar is zero, or minus. nbar={}", nbar));
    }

    let start_time = (ohlcv_end_time - 1) - SEC(window_sec) * (nbar -1); 
    let start_time = FLOOR_SEC(start_time, window_sec);

    Ok(start_time)
}

#[cfg(test)]
mod session_tests {
    use super::*;
    use rbot_lib::common::{init_debug_log, parse_time};

    #[test]
    fn test_int_to_base64() {
        assert_eq!(Session::int_to_base64(0), "A");
        assert_eq!(Session::int_to_base64(63), "_");
        assert_eq!(Session::int_to_base64(64), "AB");
        assert_eq!(Session::int_to_base64(-64), "AB");
        assert!(!Session::int_to_base64(i64::MIN).is_empty());
    }


    #[test]
    fn test_calc_ohlcv_start() -> anyhow::Result<()>{
        init_debug_log();

        let t1 = parse_time("2024-07-10T00:00:00.000000+00:00");

        // if ndays = 0, raize an error.
        let result = calc_ohlcv_start(t1, 60, 0);
        log::debug!("{:?}", result);
        assert!(result.is_err());

        let result = calc_ohlcv_start(t1, 60, 1);
        log::debug!("{:?}", result);
        assert!(result.is_ok());
        let start = result.unwrap();
        log::debug!("start: {:?} ({:?})", time_string(start), start);
        log::debug!("end: {:?} ({:?})", time_string(t1), t1);

        assert_eq!(calc_ohlcv_start(parse_time("2024-07-10T00:00:00.000000+00:00"), 60, 1)?, parse_time("2024-07-09T23:59:00.000000+00:00"));

        let result = calc_ohlcv_start(t1, 60, 2);
        log::debug!("{:?}", result);
        assert!(result.is_ok());
        let start = result.unwrap();
        log::debug!("start: {:?} ({:?})", time_string(start), start);
        log::debug!("end: {:?} ({:?})", time_string(t1), t1);


        assert_eq!(calc_ohlcv_start(parse_time("2024-07-10T00:00:00.000000+00:00"), 60, 2)?, parse_time("2024-07-09T23:58:00.000000+00:00"));



        assert_eq!(calc_ohlcv_start(parse_time("2024-07-10T00:00:00.000000+00:00"), 3600, 1)?, parse_time("2024-07-09T23:00:00.000000+00:00"));
        assert_eq!(calc_ohlcv_start(parse_time("2024-07-10T00:00:00.000000+00:00"), 3600, 2)?, parse_time("2024-07-09T22:00:00.000000+00:00"));

        Ok(()) 
    }

    /*
    use rbot_lib::common::init_debug_log;

    use super::*;
    */

    /*
    fn new_session() -> Session {
        Python::initialize();

        let config = BinanceConfig::BTCUSDT();
        let binance = BinanceMarket::new(&config);

        Python::attach(|py| {
            let session = Session::new(Py::new(py, binance).unwrap().into_any(), ExecuteMode::BackTest, None, true);

            session
        })
    }

    #[test]
    fn test_open_plus_position() {
        let mut session = new_session();
        session.open_position(dec![100.0], dec![10.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![10.0]);
        assert_eq!(session.profit, dec![0.0]);

        session.open_position(dec![200.0], dec![10.0]);
        assert_eq!(session.average_price, dec![150.0]);
        assert_eq!(session.position, dec![20.0]);
    }

    #[test]
    fn test_open_minus_position() {
        let mut session = new_session();
        session.open_position(dec![100.0], dec![-10.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-10.0]);

        session.open_position(dec![200.0], dec![-10.0]);
        assert_eq!(session.average_price, dec![150.0]);
        assert_eq!(session.position, dec![-20.0]);
    }

TODO    #[test]
    fn test_close_position_less_than_position() {
        //init_debug_log();
        let mut session = new_session();
        session.open_position(dec![100.0], dec![10.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![10.0]);

        session.close_position(dec![150.0], dec![-5.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![5.0]);

        // 150 * 5 - 100 * 5 = 250
        assert_eq!(session.profit, dec![250.0]);
    }

    #[test]
    fn test_close_position_less_than_position_minus() {
        //init_debug_log();
        let mut session = new_session();
        session.open_position(dec![100.0], dec![-10.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-10.0]);

        session.close_position(dec![150.0], dec![5.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-5.0]);

        // 150 * 5 - 100 * 5 = 250
        assert_eq!(session.profit, dec![-250.0]);
    }

    #[test]
    fn test_close_position_greater_than_position() {
        // init_debug_log();
        let mut session = new_session();
        session.open_position(dec![100.0], dec![10.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![10.0]);

        // TODO: Fic profit calculation
        session.close_position(dec![150.0], dec![-11.0]);
        assert_eq!(session.profit, dec![500.0]);
        assert_eq!(session.position, dec![-1.0]);
        assert_eq!(session.average_price, dec![150.0]);
    }

    #[test]
    fn test_close_position_greater_than_position_minus() {
        init_debug_log();
        let mut session = new_session();
        session.open_position(dec![100.0], dec![-10.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-10.0]);

        // TODO: Fic profit calculation
        session.close_position(dec![150.0], dec![11.0]);
        assert_eq!(session.profit, dec![-500.0]);
        assert_eq!(session.position, dec![1.0]);
        assert_eq!(session.average_price, dec![150.0]);
    }

    #[test]
    fn test_close_position_break_outsample() {
        //init_debug_log();
        let mut session = new_session();
        session.open_position(dec![100.0], dec![-0.00095]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-0.00095]);

        session.open_position(dec![100.0], dec![-0.00905]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-0.01]);

        session.close_position(dec![100.0], dec![0.00101]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![-0.00899]);

        session.close_position(dec![100.0], dec![0.01899]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![0.01]);
    }

    /*
    #[test]
    fn test_change_position() {
        let mut session = new_session();

        // buy 10
        session.change_psudo_position(dec![100.0], dec![10.0], dec![1000.0]);
        assert_eq!(session.average_price, dec![100.0]);
        assert_eq!(session.position, dec![10.0]);

        // buy more 10, with 200 price
        session.change_psudo_position(dec![200.0], dec![10.0], dec![2000.0]);
        assert_eq!(session.average_price, dec![150.0]);
        assert_eq!(session.position, dec![20.0]);
        assert_eq!(session.profit, dec![0.0]);

        // sell 10
        session.change_psudo_position(dec![200.0], dec![-10.0], dec![1500.0]);
        assert_eq!(session.average_price, dec![150.0]);
        assert_eq!(session.position, dec![10.0]);
        assert_eq!(session.profit, dec![500.0]);
    }
    */
    */
}

#[cfg(test)]
mod order_regression;
