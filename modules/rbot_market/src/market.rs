// Copyright(c) 2024. yasstake. All rights reserved.

use pyo3::Py;
use pyo3::PyAny;
use pyo3::PyResult;
use pyo3::Python;
use rbot_lib::common::convert_klines_to_trades;
use rbot_lib::common::flush_log;
use rbot_lib::common::time_string;
use rbot_lib::common::AccountCoins;
use rbot_lib::common::LogStatus;
use rbot_lib::common::MarketMessage;

use rbot_lib::common::ExchangeConfig;
use rbot_lib::common::PyRestBar;
use rbot_lib::common::FLOOR_SEC;
use rbot_lib::common::MICRO_SECOND;
use rbot_lib::db::convert_timems_to_datetime;
use rbot_lib::db::TradeDataFrame;
use rbot_lib::db::DayReport;
use rbot_lib::db::TradeDb;
use rbot_lib::db::TradeSender;

use rbot_lib::net::{Capability, RestPage};
use rbot_lib::net::WebSocketClient;
use rust_decimal_macros::dec;
use std::cmp::Ordering;
use std::sync::{Arc, Mutex, RwLock};

/// Serializes archive downloads in this process (see `async_download_archive`).
static ARCHIVE_DOWNLOAD_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
use std::thread::sleep;
use std::time::Duration;

use pyo3_polars::PyDataFrame;
use rbot_lib::common::BoardItem;
use rbot_lib::common::OrderBook;
use rbot_lib::net::RestApi;
use rust_decimal::Decimal;

use anyhow::anyhow;
#[allow(unused_imports)]
use anyhow::Context;

use rbot_lib::{
    common::{
        AccountPair, MarketConfig, MarketStream, MicroSec, Order, OrderSide, OrderType, Trade,
        NOW,
    },
    db::df::KEY,
};


macro_rules! check_if_enable_order {
    ($s: expr) => {
        // First, because the message below tells how to allow orders.
        rbot_lib::common::refuse_if_public_only("order")?;
        if !$s.get_enable_order_feature() {
            log::error!("Order feature is disabled.");
            return Err(anyhow!("Order feature is disabled, you can enable exchange property 'enable_order_with_my_own_risk' to True"));
        }
    };
}

pub fn generate_market_config(exchange_name: &str, symbol: &str) -> anyhow::Result<MarketConfig> {
    ExchangeConfig::open_exchange_market(exchange_name, symbol)
}

pub trait OrderInterface {
    fn set_enable_order_feature(&mut self, enable_order: bool);
    fn get_enable_order_feature(&self) -> bool;

    //------ REST API ----
    fn limit_order(
        &self,
        market_config: &MarketConfig,
        side: &str,
        price: Decimal,
        size: Decimal,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>>;

    fn market_order(
        &self,
        market_config: &MarketConfig,
        side: &str,
        size: Decimal,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>>;
    fn dry_market_order(
        &self,
        market_config: &MarketConfig,
        create_time: MicroSec,
        order_id: &str,
        client_order_id: &str,
        side: OrderSide,
        size: Decimal,
        transaction_id: &str,
    ) -> Vec<Order>;
    fn cancel_order(&self, market_config: &MarketConfig, order_id: &str) -> anyhow::Result<Order>;
    fn get_open_orders(&self, market_config: &MarketConfig) -> anyhow::Result<Vec<Order>>;
    fn get_account(&self, market_config: &MarketConfig) -> anyhow::Result<AccountPair>;
}

/// Prevent direct calls to adapter connection hooks outside the checked wrappers.
pub struct StreamDispatch(());

pub trait OrderInterfaceImpl<T>
where
    T: RestApi,
{
    fn get_restapi(&self) -> &T;

    fn set_enable_order_feature(&mut self, enable_order: bool);
    fn get_enable_order_feature(&self) -> bool;

    async fn make_order(
        &self,
        market_config: &MarketConfig,
        side: &str,
        price: Decimal,
        size: Decimal,
        order_type: OrderType,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        let order_side = OrderSide::from(side);

        let api = self.get_restapi();
        api.new_order(
            market_config,
            order_side,
            price,
            size,
            order_type,
            client_order_id,
        )
        .await
    }

    //------ REST API ----
    async fn limit_order(
        &self,
        market_config: &MarketConfig,
        side: &str,
        price: Decimal,
        size: Decimal,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        check_if_enable_order!(self);

        self.make_order(
            market_config,
            side,
            price,
            size,
            OrderType::Limit,
            client_order_id,
        )
        .await
    }

    async fn market_order(
        &self,
        market_config: &MarketConfig,
        side: &str,
        size: Decimal,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        check_if_enable_order!(self);

        self.make_order(
            market_config,
            side,
            dec![0.0],
            size,
            OrderType::Market,
            client_order_id,
        )
        .await
    }

    async fn cancel_order(
        &self,
        market_config: &MarketConfig,
        order_id: &str,
    ) -> anyhow::Result<Order> {
        check_if_enable_order!(self);

        let api = self.get_restapi();

        api.cancel_order(market_config, order_id)
            .await
            .with_context(|| {
                format!(
                    "Error in cancel_order: {:?} {:?}",
                    market_config, order_id
                )
            })
    }

    async fn get_open_orders(&self, market_config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
        let api = self.get_restapi();

        api.open_orders(market_config).await
    }

    async fn get_account(&self) -> anyhow::Result<AccountCoins> {
        let api = self.get_restapi();

        api.get_account().await
    }

    async fn async_start_user_stream(&mut self) -> anyhow::Result<()> {
        self.get_restapi().capabilities(None).require(Capability::UserStream)?;
        self.connect_user_stream(StreamDispatch(())).await
    }

    async fn connect_user_stream(&mut self, _: StreamDispatch) -> anyhow::Result<()> {
        anyhow::bail!("adapter missing user stream implementation")
    }
}

pub trait MarketInterface {
    // --- GET CONFIG INFO ----
    fn get_production(&self) -> bool;
    fn get_config(&self) -> MarketConfig;

    fn get_market_config(&self) -> MarketConfig;

    fn set_broadcast_message(&mut self, broadcast_message: bool);
    fn get_broadcast_message(&self) -> bool;

    // --- DB ---->>
    fn drop_table(&mut self) -> anyhow::Result<()>;
    fn get_cache_duration(&self) -> MicroSec;
    fn reset_cache_duration(&mut self);
    fn stop_db_thread(&mut self);
    fn cache_all_data(&mut self);
    fn get_archive_info(&self) -> (MicroSec, MicroSec);

    fn select_trades(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<PyDataFrame>;
    fn ohlcvv(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        window_sec: i64,
    ) -> anyhow::Result<PyDataFrame>;
    fn ohlcv(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        window_sec: i64,
    ) -> anyhow::Result<PyDataFrame>;
    fn vap(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        price_unit: i64,
    ) -> anyhow::Result<PyDataFrame>;
    fn info(&mut self) -> String;
    fn get_board_json(&self, size: usize) -> anyhow::Result<String>;
    fn get_board(&mut self) -> anyhow::Result<(PyDataFrame, PyDataFrame)>;
    fn get_board_vec(&self) -> anyhow::Result<(Vec<BoardItem>, Vec<BoardItem>)>;
    fn get_edge_price(&self) -> anyhow::Result<(Decimal, Decimal)>;
    fn get_running(&self) -> bool;
    fn vacuum(&self);
    fn get_file_name(&self) -> String; // get db file path
                                       //<<----------------- DB

    fn _repr_html_(&self) -> String;

    fn download(
        &mut self,
        ndays: i64,
        force: bool,
        verbose: bool,
        archive_only: bool,
        low_priority: bool,
    ) -> i64;
    fn download_latest(&mut self, verbose: bool) -> anyhow::Result<i64>;
    fn download_gap(&mut self, verbose: bool) -> anyhow::Result<i64>;
    fn expire_unfix_data(&mut self) -> anyhow::Result<()>;

    fn start_market_stream(&mut self);

    fn open_realtime_channel(&mut self) -> anyhow::Result<MarketStream>;
    fn open_backtest_channel(
        &mut self,
        time_from: MicroSec,
        time_to: MicroSec,
    ) -> anyhow::Result<MarketStream>;
}

pub trait MarketImpl<T>
where
    T: RestApi,
{
    // --- GET CONFIG INFO ----
    fn get_restapi(&self) -> &T;
    fn get_config(&self) -> MarketConfig;

    fn get_db(&self) -> Arc<Mutex<TradeDataFrame>>;

    fn get_history_web_base_url(&self) -> String;

    async fn async_start_market_stream(&mut self) -> anyhow::Result<()> {
        let caps = self.get_restapi().capabilities(Some(&self.get_config()));
        caps.require(Capability::TradeStream)?;
        caps.require(Capability::BoardStream)?;
        self.connect_market_stream(StreamDispatch(())).await
    }

    async fn connect_market_stream(&mut self, _: StreamDispatch) -> anyhow::Result<()>;

    fn db_start_up_rec(&self) -> PyResult<Py<PyAny>> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();

        let trade = lock.db_start_up_rec();
        Python::attach(|py| {
            if let Some(trade) = trade {
                Ok(Py::new(py, trade)?.into_any())
            } else {
                Ok(Python::None(py))
            }
        })
    }

    fn latest_db_rec(&self, search_before: MicroSec) -> anyhow::Result<Trade> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();

        if let Some(trade) = lock.latest_db_rec(search_before) {
            return Ok(trade);
        }

        Err(anyhow!(
            "no record from {:?}({:?})",
            time_string(search_before),
            search_before
        ))
    }

    fn cache_all_data(&mut self) -> anyhow::Result<()> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock.update_cache_all()
    }

    fn get_archive_info(&self) -> anyhow::Result<(MicroSec, MicroSec)> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();

        let start_time = lock.get_archive_start_time();
        let end_time = lock.get_archive_end_time();

        Ok((start_time, end_time))
    }

    fn get_archive_end(&self) -> anyhow::Result<MicroSec> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();

        Ok(lock.end_time())
    }

    fn get_db_info(&self) -> anyhow::Result<(MicroSec, MicroSec)> {
        let db = self.get_db();
        let lock = db.lock().unwrap();

        let start_time = lock.get_db_start_time(0);
        let end_time = lock.get_db_end_time(0);

        Ok((start_time, end_time))
    }

    fn select_trades(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();

        let mut df = lock.fetch_cache_df(start_time, end_time)?;
        convert_timems_to_datetime(&mut df)?;

        Ok(PyDataFrame(df))
    }

    fn select_db_trades(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        let mut df = lock.fetch_db_df(start_time, end_time)?;
        convert_timems_to_datetime(&mut df)?;

        Ok(PyDataFrame(df))
    }

    fn select_archive_trades(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        let mut df = lock.fetch_archive_df(start_time, end_time)?;
        convert_timems_to_datetime(&mut df)?;

        Ok(PyDataFrame(df))
    }

    fn select_cache_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        let mut df = lock.select_cache_df(start_time, end_time)?;
        convert_timems_to_datetime(&mut df)?;

        Ok(PyDataFrame(df))
    }

    fn select_cache_ohlcv_df(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        let mut df = lock.select_cache_ohlcv_df(start_time, end_time)?;
        convert_timems_to_datetime(&mut df)?;

        Ok(PyDataFrame(df))
    }

    fn ohlcvv(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        window_sec: i64,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock.py_ohlcvv_polars(start_time, end_time, window_sec)
    }

    fn ohlcv(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        window_sec: i64,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock.py_ohlcv_polars(start_time, end_time, window_sec)
    }

    fn vap(
        &mut self,
        start_time: MicroSec,
        end_time: MicroSec,
        price_unit: i64,
    ) -> anyhow::Result<PyDataFrame> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock.py_vap(start_time, end_time, price_unit)
    }

    fn start_time(&mut self) -> MicroSec {
        let db = self.get_db();
        let lock = db.lock().unwrap();
        lock.start_time()
    }

    fn end_time(&mut self) -> MicroSec {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock.end_time()
    }

    fn info(&mut self) -> String {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock.info()
    }

    fn _repr_html_(&self) -> String {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();
        lock._repr_html_()
    }

    fn get_order_book(&self) -> Arc<RwLock<OrderBook>>;

    async fn async_get_board(&mut self) -> anyhow::Result<(PyDataFrame, PyDataFrame)> {
        let orderbook = self.get_order_book();

        let (mut bids, mut asks) = {
            let lock = orderbook.read().unwrap();
            lock.get_board()?
        };

        if bids.shape().0 == 0 || asks.shape().0 == 0 {
            return Ok((PyDataFrame(bids), PyDataFrame(asks)));
        }

        let bids_edge = bids
            .column(KEY::price)
            .unwrap()
            .f64()
            .unwrap();

        let bids_edge = bids_edge.iter().max_by(|a,b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        let bids_edge = bids_edge.unwrap().unwrap_or(0.0);

        let asks_edge = asks
            .column(KEY::price)
            .unwrap()
            .f64()
            .unwrap();

        let asks_edge = asks_edge.iter().min_by(|a,b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        let asks_edge = asks_edge.unwrap().unwrap_or(0.0);

        if asks_edge < bids_edge || bids_edge == 0.0 || asks_edge == 0.0 {
            log::warn!("bids_edge({}) < asks_edge({})", bids_edge, asks_edge);

            self.async_refresh_order_book().await?;

            let orderbook = self.get_order_book();

            (bids, asks) = {
                let lock = orderbook.read().unwrap();

                lock.get_board()
            }
            .with_context(|| "Error in get_board")?;
        }

        Ok((PyDataFrame(bids), PyDataFrame(asks)))
    }

    fn get_board_json(&self, size: usize) -> anyhow::Result<String> {
        let orderbook = self.get_order_book();

        let json = {
            let lock = orderbook.read();
            if lock.is_err() {
                return Err(anyhow!("Error get lock in get_board_json {:?}", lock));
            }
            let lock = lock.unwrap();
            lock.get_json(size)?
        };

        Ok(json)
    }

    fn get_board_vec(&self) -> anyhow::Result<(Vec<BoardItem>, Vec<BoardItem>)> {
        let orderbook = self.get_order_book();

        let (bids, asks) = {
            let lock = orderbook.read().unwrap();
            lock.get_board_vec()?
        };

        Ok((bids, asks))
    }

    async fn async_get_edge_price(&mut self) -> anyhow::Result<(Decimal, Decimal)> {
        let orderbook = self.get_order_book();

        let mut edge_price = {
            let lock = orderbook.read().unwrap();
            lock.get_edge_price()
        };

        if edge_price.is_err() {
            self.async_refresh_order_book().await?;
            let lock = orderbook.read().unwrap();
            edge_price = lock.get_edge_price();
        }

        edge_price
    }

    fn open_db_channel(&mut self) -> anyhow::Result<TradeSender> {
        let db = self.get_db();
        let mut lock = db.lock().unwrap();

        lock.open_channel()
    }

    /// Wait until the trades sent so far are stored, so that the caller can read them at once.
    async fn finish_db_write(&self, tx: &TradeSender) -> anyhow::Result<()> {
        tx.flush().await?;
        self.get_db().lock().map_err(|_| anyhow!("db get lock error"))?.clear_cache();
        Ok(())
    }

    async fn async_download_recent_trades(
        &self,
        market_config: &MarketConfig,
    ) -> anyhow::Result<Vec<Trade>> {
        self.get_restapi().get_recent_trades(market_config).await
    }

    /// See `TradeDataFrame::archive_recorded`. Refused where the exchange
    /// publishes its own archive, so recorded and official days never mix.
    fn archive_recorded(
        &mut self,
        start: MicroSec,
        end: MicroSec,
        force: bool,
        allow_partial: bool,
    ) -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
        let caps = self.get_restapi().capabilities(Some(&self.get_config()));
        anyhow::ensure!(
            !matches!(caps.support(Capability::Archive), rbot_lib::net::Support::Supported),
            "{} publishes a trade archive: use download() instead",
            self.get_config().exchange_name
        );
        let db = self.get_db();
        let mut lock = db.lock().map_err(|_| anyhow!("db get lock error"))?;
        lock.archive_recorded(start, end, force, allow_partial)
    }

    /// UTC days a back test between the two times would replay.
    fn archive_dates(&mut self, time_from: MicroSec, time_to: MicroSec) -> anyhow::Result<Vec<MicroSec>> {
        let db = self.get_db();
        let lock = db.lock().map_err(|_| anyhow!("db get lock error"))?;
        lock.get_archive().select_dates(time_from, time_to)
    }

    /// Identifies the stored files that a back test between the two times would replay.
    fn archive_fingerprint(&mut self, time_from: MicroSec, time_to: MicroSec) -> anyhow::Result<String> {
        let mut archive = {
            let db = self.get_db();
            let lock = db.lock().map_err(|_| anyhow!("db get lock error"))?;
            lock.get_archive()
        };
        archive.fingerprint(time_from, time_to)
    }

    /// open back test channel
    /// returns:
    ///     actual date to start
    ///     actual date to end.
    fn open_backtest_channel(
        &mut self,
        time_from: MicroSec,
        time_to: MicroSec,
    ) -> anyhow::Result<(MicroSec, MicroSec, MarketStream)> {
        let (sender, market_stream) = MarketStream::open();

        let mut archive = {
            let db = self.get_db();
            let trade_dataframe = db.lock().unwrap();
            trade_dataframe.get_archive()
        };

        let dates = archive.select_dates(time_from, time_to)?;

        let (Some(&actual_start), Some(&actual_end)) = (dates.first(), dates.last()) else {
            anyhow::bail!("no data in archive for the requested period");
        };

        std::thread::spawn(move || {
            let result = archive.foreach(time_from, time_to, &mut |trade| {
                let message: MarketMessage = trade.into();
                sender.send(message)?;

                Ok(())
            });

            if let Err(e) = result {
                log::error!("Error in select: {:?}", e);
                // Without this a damaged file looks like the end of the data.
                let _ = sender.send(MarketMessage::ErrorMessage(format!("{e:#}")));
            }
        });

        Ok((actual_start, actual_end, market_stream))
    }

    async fn async_download<U>(
        &mut self,
        ndays: i64,
        connect_ws: bool,
        force: bool,
        force_archive: bool,
        force_recent: bool,
        verbose: bool,
    ) -> anyhow::Result<Vec<DayReport>>
    where
        U: WebSocketClient + 'static,
    {
        log::debug!("download ndays={:?}, connect_ws={:?}, force={:?}, force_archive={:?}, force_recent={:?}, verbose={:?}",
                ndays, connect_ws, force, force_archive, force_recent, verbose
        );
        // An exchange that declares no archive (Hyperliquid) still gets the
        // recent backfill. An unverified archive stays an error.
        let has_archive = Self::declared(
            &self.get_restapi().capabilities(Some(&self.get_config())),
            Capability::Archive,
        )?;
        let force_recent = if force { true } else { force_recent };

        self.async_download_realtime::<U>(connect_ws, force_recent, verbose)
            .await?;

        if has_archive {
            let force_archive = if force { true } else { force_archive };
            self.async_download_archive(ndays, force_archive, verbose).await
        } else {
            log::info!("archive download skipped: not offered by this exchange");
            Ok(Vec::new())
        }
    }

    async fn async_download_archive(
        &self,
        ndays: i64,
        force: bool,
        verbose: bool,
    ) -> anyhow::Result<Vec<DayReport>> {
        let db = self.get_db();
        let api = self.get_restapi();
        api.capabilities(Some(&self.get_config())).require(Capability::Archive)?;

        // Only one archive download at a time in this process, so two downloads never
        // write the same parquet file. This is separate from the DB lock.
        let _download_guard = ARCHIVE_DOWNLOAD_LOCK.lock().await;

        // Take a working copy of the archive under a short DB lock, then download into the
        // copy with the DB unlocked, so readers (get_db_info, ohlcv, ...) and the realtime
        // writer are not blocked for the whole download.
        let mut archive = db
            .lock()
            .map_err(|_| anyhow!("db get lock error"))?
            .get_archive();

        let days = archive.download(api, ndays, force, verbose).await?;

        let tx = {
            let mut lock = db.lock().map_err(|_| anyhow!("db get lock error"))?;
            lock.set_archive(archive);

            let archive_end = lock.get_archive_end_time();

            // Only expire the contiguous archive interval. Midnight belongs to the next day.
            let archive_start = lock.get_archive_start_time();
            let tx = lock.open_channel()?;
            if archive_start > 0 && archive_start < archive_end {
                let expire =
                    TradeDb::expire_control_message(archive_start, archive_end, true, "download archive");

                log::debug!("expire: {:?}", expire);

                tx.send(expire)?;
            }
            tx
        };
        self.finish_db_write(&tx).await?;

        Ok(days)
    }

    async fn async_download_latest(&mut self, verbose: bool) -> anyhow::Result<(i64, i64)> {
        if verbose {
            println!("async_download_lastest");
            flush_log();
        }

        let api = self.get_restapi();
        let config = self.get_config().clone();

        let mut trades = api.get_recent_trades(&config).await?;
        trades.sort_by_key(|t1| t1.time);
        let rec = trades.len() as i64;

        if rec == 0 {
            return Err(anyhow!("No data "));
        }

        trades[0].status = LogStatus::UnFixStart;

        if verbose {
            println!("from rec: {:?}", trades[0].__str__());
            println!("to   rec: {:?}", trades[(rec as usize) - 1].__str__());
            println!("rec: {}", rec);
            flush_log();
        }
        let tx = self.open_db_channel()?;

        let start_time = trades[0].time;
        let end_time = trades[(rec - 1) as usize].time;

        let expire_message =
            TradeDb::expire_control_message(start_time, end_time, false, "before download_latest");

        tx.send(expire_message)?;

        tx.send(trades)?;
        self.finish_db_write(&tx).await?;

        Ok((start_time, end_time))
    }

    async fn async_download_realtime<U>(
        &mut self,
        connect_ws: bool,
        force: bool,
        verbose: bool,
    ) -> anyhow::Result<()>
    where
        U: WebSocketClient + 'static,
    {
        let caps = self.get_restapi().capabilities(Some(&self.get_config()));
        let has_recent = Self::declared(&caps, Capability::RecentTrades)?;
        caps.backfill()?;
        if connect_ws {
            if verbose {
                println!("connect ws");
            }
            self.async_start_market_stream().await?;
            log::info!("start public ws");
        }

        // Without a recent-trades endpoint, backfill up to now and let the
        // market stream record from here on.
        let (start_time, _end_time) = if has_recent {
            self.async_download_latest(verbose).await?
        } else {
            let now = NOW();
            (now, now)
        };
        log::info!(
            "download recent {:?}->{:?} [force={:?}]",
            time_string(start_time),
            time_string(_end_time),
            force
        );

        let rec = self.latest_db_rec(start_time);

        let range_from = if force {
            log::info!("force download");
            0 // from begining
        } else if rec.is_err() {
            log::info!("repave all");
            0 // from begining
        } else {
            let t = rec.unwrap().time;
            log::info!("download from {:?}", time_string(t));

            if caps.backfill()? == Capability::TradesRange {
                t
            } else {
                // Candles replace what is stored from here on. Keep the last stored trade.
                t + 1
            }
        };

        self.async_download_range(range_from, start_time, verbose)
            .await?;

        Ok(())
    }

    fn calc_db_time(
        &self,
        time_from: MicroSec,
        time_to: MicroSec,
    ) -> anyhow::Result<(MicroSec, MicroSec)> {
        let (_start_t, archive_end) = self.get_archive_info()?;

        let archive_end = if archive_end == 0 {
            TradeDataFrame::archive_end_default()
        } else {
            archive_end
        };

        let time_from = if time_from < archive_end {
            archive_end
        } else {
            time_from
        };

        let time_to = if time_to == 0 { NOW() } else { time_to };

        Ok((time_from, time_to))
    }

    async fn _async_download_range_virtual(
        &mut self,
        time_from: MicroSec,
        time_to: MicroSec,
        verbose: bool,
    ) -> anyhow::Result<i64> {
        if verbose {
            println!(
                "download_range_virtual from={}({}) to={}({})",
                time_from,
                time_string(time_from),
                time_to,
                time_string(time_to)
            )
        }

        self.get_restapi().capabilities(Some(&self.get_config())).require(Capability::Klines)?;
        let width = self.get_restapi().klines_width();
        if width <= 0 {
            return Err(anyhow!("Kline-based gap filling is unsupported for this exchange"));
        }
        let tx = self.open_db_channel()?;
        let api = self.get_restapi();
        let (time_from, time_to) = self.calc_db_time(time_from, time_to)?;
        let time_to = FLOOR_SEC(time_to, width);
        if time_to <= time_from {
            return Ok(0);
        }
        let expire_message = TradeDb::expire_control_message(
            time_from,
            // Not later: the rest of this minute has real trades and no candle.
            time_to,
            true,
            "before download_range_virtual",
        );

        let mut pages = Vec::new();
        let mut trade_page = RestPage::New;
        let mut rec = 0;

        loop {
            let (klines, page) = api
                .get_klines(&self.get_config(), time_from, time_to, &trade_page)
                .await?;

            let l = klines.len();
            let mut trades: Vec<Trade> = convert_klines_to_trades(klines, width);

            trades.retain(|trade| trade.time >= time_from && trade.time < time_to);

            if verbose {
                println!(
                    "download_range (loop) {}({}) {}({}) {}[rec]",
                    time_string(time_from),
                    time_from,
                    time_string(time_to),
                    time_to,
                    l
                );
            }
            let l = trades.len();

            rec += l as i64;
            pages.push(trades);

            if page == RestPage::Done {
                break;
            }
            anyhow::ensure!(page != trade_page, "kline cursor did not advance");
            trade_page = page;
        }

        // Only now, so that a failed request does not leave a hole.
        tx.send(expire_message)?;
        for trades in pages {
            tx.send(trades)?;
        }
        self.finish_db_write(&tx).await?;

        Ok(rec)
    }

    async fn async_download_range(
        &mut self,
        time_from: MicroSec,
        time_to: MicroSec,
        verbose: bool,
    ) -> anyhow::Result<i64> {
        let caps = self.get_restapi().capabilities(Some(&self.get_config()));
        let start = self.backfill_start(time_from);
        if caps.backfill()? == Capability::TradesRange {
            self._async_download_range(start, time_to, verbose).await
        } else {
            self._async_download_range_virtual(start, time_to, verbose).await
        }
    }

    fn backfill_start(&self, start: MicroSec) -> MicroSec { start }

    /// `true` if supported, `false` if the adapter declares it unsupported,
    /// and an error if it is unverified.
    fn declared(caps: &rbot_lib::net::Capabilities, op: Capability) -> anyhow::Result<bool> {
        match caps.support(op) {
            rbot_lib::net::Support::Supported => Ok(true),
            rbot_lib::net::Support::Unsupported(_) => Ok(false),
            rbot_lib::net::Support::Unverified => {
                caps.require(op)?;
                Ok(true)
            }
        }
    }

    async fn _async_download_range(
        &mut self,
        time_from: MicroSec,
        time_to: MicroSec,
        verbose: bool,
    ) -> anyhow::Result<i64> {
        self.get_restapi().capabilities(Some(&self.get_config())).require(Capability::TradesRange)?;
        let mut time_from = time_from;

        if verbose {
            println!(
                "download_range from={}({}) to={}({})",
                time_from,
                time_string(time_from),
                time_to,
                time_string(time_to)
            )
        }

        if let Ok((_start, end)) = self.get_archive_info() {
            if time_from < end {
                time_from = end;
            }
        }

        if time_to != 0 && time_from >= time_to {
            return Ok(0);
        }
        let tx = self.open_db_channel()?;

        let api = self.get_restapi();

        let mut trade_page = RestPage::New;
        let mut rec = 0;

        let mut bar = PyRestBar::new();

        if verbose {
            let range = if time_to == 0 {
                NOW() - time_from
            } else {
                time_to - time_from
            };
            bar.init(range, true, true);
        }

        loop {
            let now = NOW();
            let (trades, page) = api
                .get_trades(&self.get_config(), time_from, time_to, &trade_page)
                .await?;

            let l = trades.len();

            if l > 0 {
                if verbose {
                    let first = &trades[0];
                    let last = &trades[l - 1];
                    bar.diff_update(last.time - first.time);
                    bar.set_status(&format!("Downloading {} -> {} [{l} rec]",
                        time_string(first.time), time_string(last.time)));
                }
                rec += l as i64;
                tx.send(trades)?;
            }
            anyhow::ensure!(page != trade_page, "trade cursor did not advance");
            if page == RestPage::Done {
                break;
            }
            trade_page = page;

            let duration = NOW() - now;
            if duration < 250_000 {
                sleep(Duration::from_millis(((250_000 - duration) / 1_000) as u64));
            } else {
                sleep(Duration::from_millis(150));
            }
        }
        self.finish_db_write(&tx).await?;

        Ok(rec)
    }

    async fn async_refresh_order_book(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.get_order_book().read().unwrap().depth_managed(),
            "stream owns order book synchronization");
        let api = self.get_restapi();
        let config = self.get_config();
        let board = api.get_board_snapshot(&config).await?;

        let book = self.get_order_book();
        let mut lock = book.write().unwrap();
        lock.update(&board);

        Ok(())
    }
}
