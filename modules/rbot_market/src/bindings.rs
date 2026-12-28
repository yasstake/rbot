//! Shared Python method signatures. PyO3 needs the complete impl at expansion time.
use pyo3::prelude::*;
use rbot_lib::{common::MarketConfig, net::RestApi};

#[doc(hidden)]
pub fn python_capabilities<'py>(
    py: Python<'py>,
    api: &impl RestApi,
    config: &Bound<'_, PyAny>,
) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
    let config = if let Ok(symbol) = config.extract::<String>() {
        crate::generate_market_config(&api.get_exchange().get_exchange_name(), &symbol)?
    } else {
        config.extract::<MarketConfig>()?
    };
    api.capabilities(Some(&config)).to_python(py)
}

#[doc(hidden)]
pub fn order_error(error: anyhow::Error) -> PyErr {
    if error.is::<rbot_lib::common::PreflightFailure>() {
        rbot_lib::common::OrderValidationError::new_err(error.to_string())
    } else {
        error.into()
    }
}

/// Tell the user which days `download` could not store, whatever `verbose` says.
pub fn warn_missing_days(days: &[rbot_lib::db::DayReport]) -> pyo3::PyResult<()> {
    const LISTED: usize = 10;
    let mut parts = Vec::new();
    for (status, meaning) in [
        ("missing", "the exchange has no file"),
        ("failed", "download failed"),
        ("skipped", "not tried after repeated failures"),
    ] {
        let names: Vec<_> = days.iter().filter(|day| day["status"] == status).map(|day| day["date"].as_str()).collect();
        if !names.is_empty() {
            let more = if LISTED < names.len() { ", ..." } else { "" };
            parts.push(format!("{} day(s) {meaning}: {}{more}", names.len(), names[..names.len().min(LISTED)].join(", ")));
        }
    }
    if parts.is_empty() {
        return Ok(());
    }
    if let Some(error) = days.iter().find_map(|day| (day["status"] == "failed").then(|| day.get("error"))?) {
        parts.push(format!("first error: {}", error.replace('\0', "")));
    }
    let text = std::ffi::CString::new(format!("some days were not downloaded. {}", parts.join("; ")))?;
    Python::attach(|py| PyErr::warn(py, &py.get_type::<pyo3::exceptions::PyUserWarning>(), &text, 1))
}

#[macro_export]
macro_rules! python_exchange {
    ($name:ident, $($custom:item)*) => {
        #[pymethods]
        impl $name {
            $($custom)*
            pub fn capabilities<'py>(&self, py: Python<'py>, config: &Bound<'_, PyAny>) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
                $crate::python_capabilities(py, &self.api, config)
            }

            #[setter]
            pub fn set_enable_order_with_my_own_risk(&mut self, enable_order: bool) {
                self.set_enable_order_feature(enable_order);
            }

            #[getter]
            pub fn get_enable_order_with_my_own_risk(&self) -> bool {
                self.get_enable_order_feature()
            }

            #[pyo3(signature = (market_config, side, price, size, client_order_id=None))]
            pub fn limit_order(
                &self,
                market_config: &MarketConfig,
                side: &str,
                price: Decimal,
                size: Decimal,
                client_order_id: Option<&str>,
            ) -> pyo3::PyResult<Vec<Order>> {
                BLOCK_ON(async {
                    OrderInterfaceImpl::limit_order(self, market_config, side, price, size, client_order_id)
                        .await
                }).map_err($crate::order_error)
            }

            #[pyo3(signature = (market_config, side, size, client_order_id=None))]
            pub fn market_order(
                &self,
                market_config: &MarketConfig,
                side: &str,
                size: Decimal,
                client_order_id: Option<&str>,
            ) -> pyo3::PyResult<Vec<Order>> {
                BLOCK_ON(async {
                    OrderInterfaceImpl::market_order(self, market_config, side, size, client_order_id).await
                }).map_err($crate::order_error)
            }

            pub fn cancel_order(
                &self,
                market_config: &MarketConfig,
                order_id: &str,
            ) -> anyhow::Result<Order> {
                BLOCK_ON(async { OrderInterfaceImpl::cancel_order(self, market_config, order_id).await })
            }

            pub fn get_order_status(&self, market_config: &MarketConfig, id: &str, by_client: bool) -> anyhow::Result<Option<Order>> {
                BLOCK_ON(async {
                    rbot_lib::net::RestApi::lookup_order(&self.api, market_config, id, by_client).await
                })
            }

            pub fn get_open_orders(&self, market_config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
                BLOCK_ON(async { OrderInterfaceImpl::get_open_orders(self, market_config).await })
            }

            #[getter]
            pub fn get_account(&self) -> anyhow::Result<AccountCoins> {
                BLOCK_ON(async { OrderInterfaceImpl::get_account(self).await })
            }

            #[getter]
            fn _user_feed(&self) -> rbot_lib::common::UserFeed {
                self.user_feed.clone()
            }

            #[getter]
            pub fn user_stream_ready(&self) -> bool {
                self.user_handler.as_ref().is_some_and($crate::ManagedStream::ready)
            }

            /// False once the stream has ended for good. Stays true while it reconnects.
            #[getter]
            pub fn user_stream_alive(&self) -> bool {
                self.user_handler.as_ref().is_some_and($crate::ManagedStream::alive)
            }

            pub fn open_user_stream(&mut self) -> anyhow::Result<()> {
                BLOCK_ON(async { OrderInterfaceImpl::async_start_user_stream(self).await })
            }

        }
    };
}

#[macro_export]
macro_rules! python_market {
    ($name:ident, $ws:ty, $($custom:item)*) => {
        #[pymethods]
        impl $name {
            $($custom)*
            #[getter]
            fn get_config(&self) -> MarketConfig {
                MarketImpl::get_config(self)
            }

            #[getter]
            fn get_start_time(&mut self) -> MicroSec {
                MarketImpl::start_time(self)
            }

            #[getter]
            fn get_end_time(&mut self) -> MicroSec {
                MarketImpl::end_time(self)
            }

            #[getter]
            fn get_archive_info(&self) -> anyhow::Result<(MicroSec, MicroSec)> {
                MarketImpl::get_archive_info(self)
            }

            #[getter]
            fn get_db_info(&self) -> anyhow::Result<(MicroSec, MicroSec)> {
                MarketImpl::get_db_info(self)
            }

            fn select_trades(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::select_trades(self, start_time, end_time)
            }

            fn _select_db_trades(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::select_db_trades(self, start_time, end_time)
            }

            fn _select_archive_trades(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::select_archive_trades(self, start_time, end_time)
            }

            fn _select_cache_df(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::select_cache_df(self, start_time, end_time)
            }

            fn _select_cache_ohlcv_df(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::select_cache_ohlcv_df(self, start_time, end_time)
            }

            fn ohlcvv(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
                window_sec: i64,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::ohlcvv(self, start_time, end_time, window_sec)
            }

            fn ohlcv(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
                window_sec: i64,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::ohlcv(self, start_time, end_time, window_sec)
            }

            fn vap(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
                price_unit: i64,
            ) -> anyhow::Result<PyDataFrame> {
                MarketImpl::vap(self, start_time, end_time, price_unit)
            }

            fn get_board_json(&self, size: usize) -> anyhow::Result<String> {
                MarketImpl::get_board_json(self, size)
            }

            #[getter]
            fn get_board(&mut self) -> anyhow::Result<(PyDataFrame, PyDataFrame)> {
                BLOCK_ON(async {
                    MarketImpl::async_get_board(self).await
                })
            }

            #[getter]
            fn get_board_vec(&self) -> anyhow::Result<(Vec<BoardItem>, Vec<BoardItem>)> {
                MarketImpl::get_board_vec(self)
            }

            #[getter]
            fn get_edge_price(&mut self) -> anyhow::Result<(Decimal, Decimal)> {
                BLOCK_ON(async {
                    MarketImpl::async_get_edge_price(self).await
                })
            }

            fn _repr_html_(&self) -> String {
                MarketImpl::_repr_html_(self)
            }

            /// Download the trades of the last `ndays` days: recent ones and public daily files.
            ///
            /// Returns the daily files it tried, newest first, as dicts. `date` and `status`
            /// (`downloaded`, `missing`, `failed` or `skipped`) are always there, `records` only
            /// if `downloaded`, and `error` only if `missing` or `failed`. Days already stored
            /// are left out. A `UserWarning` names the days that could not
            /// be downloaded. It is an error if files failed and none could be downloaded.
            #[pyo3(signature = (ndays, *, connect_ws=false, force=false, force_archive=false, force_recent=false, verbose=false))]
            fn download(
                &mut self,
                ndays: i64,
                connect_ws: bool,
                force: bool,
                force_archive: bool,
                force_recent: bool,
                verbose: bool,
            ) -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
                let days = BLOCK_ON(async {
                    MarketImpl::async_download::<$ws>(
                        self,
                        ndays,
                        connect_ws,
                        force,
                        force_archive,
                        force_recent,
                        verbose,
                    )
                    .await
                })?;
                // The user should always know where the files are.
                let db = MarketImpl::get_db(self);
                let file = db.lock().map_err(|_| anyhow::anyhow!("trade data lock failed"))?
                    .get_archive().file_path(0);
                // <market>/PRODUCTION holds the recent trades, and ARCHIVE in it the daily files.
                println!("Data folder: {}", file.ancestors().nth(2).unwrap_or(&file).display());
                $crate::warn_missing_days(&days)?;
                Ok(days)
            }

            fn verify_data(&self, start: MicroSec, end: MicroSec) -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
                let db = MarketImpl::get_db(self);
                let lock = db.lock().map_err(|_| anyhow::anyhow!("trade data lock failed"))?;
                lock.verify_data(start, end)
            }

            /// What the stream missed while it was reconnecting, and how it was filled. Only what
            /// is newer than the archive.
            #[pyo3(signature = (start=0, end=0))]
            fn stream_gaps(&self, start: MicroSec, end: MicroSec) -> anyhow::Result<Vec<rbot_lib::db::StreamGap>> {
                let db = MarketImpl::get_db(self);
                let mut lock = db.lock().map_err(|_| anyhow::anyhow!("trade data lock failed"))?;
                lock.stream_gaps(start, end)
            }

            /// Archive the trades recorded in the DB, one parquet file per
            /// completed UTC day, for exchanges without a public archive.
            #[pyo3(signature = (start=0, end=0, *, force=false, allow_partial=false))]
            fn archive_recorded(&mut self, start: MicroSec, end: MicroSec, force: bool, allow_partial: bool)
                -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
                MarketImpl::archive_recorded(self, start, end, force, allow_partial)
            }

            #[pyo3(signature = (start, end, *, include_unverified=false))]
            fn repair_data(&mut self, start: MicroSec, end: MicroSec, include_unverified: bool)
                -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
                let db = MarketImpl::get_db(self);
                let mut lock = db.lock().map_err(|_| anyhow::anyhow!("trade data lock failed"))?;
                BLOCK_ON(lock.repair_data(MarketImpl::get_restapi(self), start, end, include_unverified))
            }

            #[pyo3(signature = (ndays, force=false, verbose=false))]
            fn _download_archive(&mut self, ndays: i64, force: bool, verbose: bool)
                -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
                BLOCK_ON(async { MarketImpl::async_download_archive(self, ndays, force, verbose).await })
            }

            fn _download_realtime(
                &mut self,
                force: bool,
                connect_ws: bool,
                verbose: bool,
            ) -> anyhow::Result<()> {
                BLOCK_ON(async {
                    MarketImpl::async_download_realtime::<$ws>(self, connect_ws, force, verbose).await
                })
            }

            /// UTC days (us) held in the local archive between the two times.
            fn archive_dates(&mut self, time_from: MicroSec, time_to: MicroSec) -> anyhow::Result<Vec<MicroSec>> {
                MarketImpl::archive_dates(self, time_from, time_to)
            }

            /// Identifies the archive files between the two times by name, size and file end.
            fn archive_fingerprint(&mut self, time_from: MicroSec, time_to: MicroSec) -> anyhow::Result<String> {
                MarketImpl::archive_fingerprint(self, time_from, time_to)
            }

            fn open_backtest_channel(
                &mut self,
                time_from: MicroSec,
                time_to: MicroSec,
            ) -> anyhow::Result<(MicroSec, MicroSec, MarketStream)> {
                MarketImpl::open_backtest_channel(self, time_from, time_to)
            }

            #[getter]
            fn market_stream_ready(&self) -> bool {
                self.public_handler.as_ref().is_some_and($crate::ManagedStream::ready)
                    && self.board.read().unwrap().depth_ready()
            }

            /// False once the stream has ended for good. Stays true while it reconnects.
            #[getter]
            fn market_stream_alive(&self) -> bool {
                self.public_handler.as_ref().is_some_and($crate::ManagedStream::alive)
            }

            #[getter]
            fn board_ready(&self) -> bool {
                self.market_stream_ready()
            }

            #[getter]
            fn board_update_id(&self) -> Option<u64> {
                let book = self.board.read().unwrap();
                book.depth_update_id()
            }

            fn open_market_stream(&mut self) -> anyhow::Result<()> {
                BLOCK_ON(async {
                    self.async_start_market_stream().await
                })
            }

            fn vaccum(&self) -> anyhow::Result<()> {
                MarketImpl::get_db(self).lock().unwrap().vacuum()
            }

            fn _cache_all_data(&mut self) -> anyhow::Result<()> {
                MarketImpl::cache_all_data(self)
            }

            #[pyo3(signature = (verbose=false))]
            fn _download_latest(&mut self, verbose: bool) -> anyhow::Result<(i64, i64)> {
                BLOCK_ON(async {
                    MarketImpl::async_download_latest(self, verbose).await
                })
            }

            fn _latest_db_rec(&self, search_before: MicroSec) -> anyhow::Result<Trade> {
                let search_before = if 0 < search_before {
                    search_before
                } else {
                    NOW() + DAYS(1) // search from future
                };

                MarketImpl::latest_db_rec(self, search_before)
            }

            fn _last_db_sequence_start_rec(&self) -> PyResult<Py<PyAny>> {
                MarketImpl::db_start_up_rec(self)
            }

            fn _download_range(
                &mut self,
                start_time: MicroSec,
                end_time: MicroSec,
                verbose: bool,
            ) -> anyhow::Result<i64> {
                BLOCK_ON(async {
                    MarketImpl::_async_download_range(self, start_time, end_time, verbose).await
                })
            }
        }
    };
}

/// Implement the shared DB, order book and public feed wiring for a concrete market.
/// Optional items override policy hooks such as the earliest backfill time.
#[macro_export]
macro_rules! market_adapter {
    ($name:ident, $api:ident, $ws:ident, $depth:expr, $sequence:ident, $($policy:item)*) => {
        impl $name {
            pub async fn async_new(
                server_config: &ExchangeConfig,
                config: &MarketConfig,
            ) -> anyhow::Result<Self> {
                let db = TradeDataFrame::get(config, server_config.is_production())?;
                Ok(Self {
                    server_config: server_config.clone(),
                    api: $api::new(server_config),
                    config: config.clone(),
                    db,
                    board: Arc::new(RwLock::new(OrderBook::with_environment(config, $depth, Some(server_config.is_production())))),
                    public_handler: None,
                })
            }
        }

        impl MarketImpl<$api> for $name {
            fn get_restapi(&self) -> &$api {
                &self.api
            }

            fn get_config(&self) -> MarketConfig {
                self.config.clone()
            }

            fn get_db(&self) -> Arc<Mutex<TradeDataFrame>> {
                self.db.clone()
            }

            fn get_history_web_base_url(&self) -> String {
                self.server_config.get_historical_web_base()
            }

            async fn connect_market_stream(&mut self, _: $crate::StreamDispatch) -> anyhow::Result<()>
            {
                if $crate::ManagedStream::running(&self.public_handler)? {
                    log::info!("market stream is already running.");
                    return Ok(());
                }

                let db_channel = {
                    let mut lock = self.db.lock().unwrap();
                    lock.open_channel()
                }?;

                let orderbook = self.board.clone();

                let server_config = self.server_config.clone();
                let config = self.config.clone();


                let policy = rbot_lib::common::DepthPolicy::$sequence;
                if policy == rbot_lib::common::DepthPolicy::InclusiveRange {
                    rbot_lib::net::RestApi::capabilities(&self.api, Some(&config))
                        .require(rbot_lib::net::Capability::BoardSnapshot)?;
                }
                let market = config.clone();
                let key = rbot_lib::common::FeedKey {
                    exchange: config.exchange_name.clone(),
                    category: config.trade_category.clone(),
                    symbol: config.trade_symbol.clone(),
                    production: server_config.is_production(),
                };
                let gaps = {
                    let filler = $crate::GapFiller {
                        api: $api::new(&server_config),
                        config: config.clone(),
                        production: server_config.is_production(),
                        db: self.db.clone(),
                        writer: db_channel.clone(),
                    };
                    Arc::new($crate::StreamGaps::start(|found| filler.run(found)))
                };
                let feed = $crate::ManagedStream::start(
                    move || {
                        let server = server_config.clone();
                        let config = market.clone();
                        let mut depth = $crate::LiveDepth::new(orderbook.clone(), policy);
                        async move {
                            let mut ws = $ws::new(&server, &config).await;
                            ws.connect().await?;
                            let api = $api::new(&server);
                            depth.initialize(ws.open_stream().await, ||
                                rbot_lib::net::RestApi::get_board_snapshot(&api, &config)
                            ).await?;
                            Ok((ws, depth))
                        }
                    },
                    move |(mut ws, depth)| {
                        let (config, db, gaps) = (config.clone(), db_channel.clone(), gaps.clone());
                        async move {
                            gaps.connected();
                            let last = $crate::publish_market_stream(config, db, depth, ws.open_stream().await).await;
                            gaps.disconnected(last);
                        }
                    },
                ).await?;
                rbot_lib::common::MARKET_HUB.add_feed(key, feed.probe());
                self.public_handler = Some(feed);

                Ok(())
            }

            fn get_order_book(&self) -> Arc<RwLock<OrderBook>> {
                self.board.clone()
            }

            $($policy)*
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbot_lib::db::DayReport;

    #[test]
    fn download_warns_about_days_it_did_not_get() {
        Python::initialize();
        let day = |date: &str, status: &str| {
            DayReport::from([("date".into(), date.into()), ("status".into(), status.into())])
        };
        Python::attach(|py| {
            // As errors, warnings can be read back here.
            let warnings = py.import("warnings").unwrap();
            let caught = warnings.call_method1("catch_warnings", ()).unwrap();
            caught.call_method0("__enter__").unwrap();
            warnings.call_method1("simplefilter", ("error",)).unwrap();
            warn_missing_days(&[]).unwrap();
            warn_missing_days(&[day("20250103", "downloaded")]).unwrap();
            let mut failed = day("20250102", "failed");
            failed.insert("error".into(), "HTTP status: 503".into());
            let error = warn_missing_days(&[day("20250103", "missing"), failed, day("20250101", "skipped")]).unwrap_err();
            caught.call_method1("__exit__", (py.None(), py.None(), py.None())).unwrap();
            assert!(error.is_instance_of::<pyo3::exceptions::PyUserWarning>(py));
            let text = error.to_string();
            for part in ["20250103", "20250102", "20250101", "HTTP status: 503"] {
                assert!(text.contains(part), "{text}");
            }
        });
    }
}
