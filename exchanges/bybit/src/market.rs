// Copyright(c) 2022-2024. yasstake. All rights reserved.
#![allow(unused_imports)]
#![allow(dead_code)]
#![allow(unused)]

use chrono::Datelike;
// use crossbeam_channel::Receiver;
use crossbeam_channel::Sender;
use csv::StringRecord;

use polars::prelude::*;
use pyo3::ffi::getter;

use std::sync::{Arc, Mutex, RwLock};

use std::thread::sleep;
use std::time::Duration;

use rbot_lib::common::{
    convert_klines_to_trades, flush_log, time_string, to_naive_datetime, AccountCoins, AccountPair,
    BoardItem, BoardTransfer, LogStatus, MarketConfig, MarketMessage, MarketStream, MicroSec,
    MultiMarketMessage, Order, OrderBook, OrderBookRaw, OrderSide, OrderStatus, OrderType,
    ExchangeConfig, Trade, DAYS, FLOOR_DAY, HHMM, MARKET_HUB, NOW, SEC,
};

use rbot_lib::db::{db_full_path, TradeArchive, TradeDataFrame, TradeDb, KEY};
use rbot_lib::net::{latest_archive_date, BroadcastMessage, RestApi, RestPage, UdpSender, WebSocketClient};

use rbot_market::{generate_market_config, MarketImpl};
use rbot_market::{MarketInterface, OrderInterface, OrderInterfaceImpl};

use crate::{market, BYBIT_BOARD_DEPTH};
use crate::message::BybitUserWsMessage;

use crate::rest::BybitRestApi;
use crate::ws::{BybitPrivateWsClient, BybitPublicWsClient, BybitWsOpMessage};

use pyo3::prelude::*;
use pyo3_polars::PyDataFrame;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use super::config::BybitServerConfig;

use super::message::BybitOrderStatus;
use super::message::{BybitAccountInformation, BybitPublicWsMessage};


use rbot_blockon::BLOCK_ON;

use anyhow::anyhow;


pub const BYBIT: &str = "BYBIT";

#[pyclass]
pub struct Bybit {
    production: bool,
    enable_order: bool,
    server_config: ExchangeConfig,
    user_handler: Option<rbot_market::ManagedStream>,
    user_feed: rbot_lib::common::UserFeed,
    api: BybitRestApi,
}

rbot_market::python_exchange! { Bybit,
    #[new]
    #[pyo3(signature = (production=false))]
    pub fn new(production: bool) -> Self {
        let server_config = BybitServerConfig::new(production);
        let api = BybitRestApi::new(&server_config);

        Bybit {
            production,
            enable_order: false,
            server_config,
            user_handler: None,
            user_feed: Default::default(),
            api,
        }
    }

    #[getter]
    fn get_production(&self) -> bool {
        self.server_config.is_production()
    }

    pub fn open_market(&self, symbol: &str) -> anyhow::Result<BybitMarket> {
        let config = generate_market_config(&self.server_config.get_exchange_name(), symbol)?;

        Ok(BybitMarket::new(&self.server_config, &config))
    }

    /// Record the public order book into `folder`. Not public: for the `rbot-ai` commands.
    #[pyo3(signature = (symbol, folder, seconds, note=None))]
    fn _capture_board(&self, py: Python, symbol: &str, folder: std::path::PathBuf, seconds: u64, note: Option<String>) -> anyhow::Result<String> {
        rbot_market::run_capture::<crate::BybitBoardFeed>(py, &self.api, symbol, &folder, seconds, note)
    }

    pub fn __str__(&self) -> String {
        format!(
            "{{production: {}, enable_order: {}, server_config: {:?} }}",
            self.production, self.enable_order, self.server_config
        )
    }
}

impl OrderInterfaceImpl<BybitRestApi> for Bybit {
    fn get_restapi(&self) -> &BybitRestApi {
        &self.api
    }

    fn set_enable_order_feature(&mut self, enable_order: bool) {
        self.enable_order = enable_order;
    }

    fn get_enable_order_feature(&self) -> bool {
        self.enable_order
    }

    async fn connect_user_stream(&mut self, _: rbot_market::StreamDispatch) -> anyhow::Result<()> {
        rbot_market::managed_user_stream!(self, BybitPrivateWsClient)
    }
}

#[pyclass]
pub struct BybitMarket {
    pub server_config: ExchangeConfig,
    pub api: BybitRestApi,
    pub config: MarketConfig,
    pub db: Arc<Mutex<TradeDataFrame>>,
    pub board: Arc<RwLock<OrderBook>>,
    pub public_handler: Option<rbot_market::ManagedStream>,
}

rbot_market::python_market! { BybitMarket, BybitPublicWsClient,
    #[new]
    pub fn new(server_config: &ExchangeConfig, config: &MarketConfig) -> Self {
        log::debug!("open market BybitMarket::new");
        BLOCK_ON(async { Self::async_new(server_config, config).await.unwrap() })
    }
}

rbot_market::market_adapter! { BybitMarket, BybitRestApi, BybitPublicWsClient, BYBIT_BOARD_DEPTH, StreamSnapshot,
}

#[cfg(test)]
mod bybit_test {
    use rbot_lib::common::init_debug_log;
    use rbot_market::OrderInterfaceImpl;
    use rust_decimal_macros::dec;

    use crate::{Bybit, BybitConfig};

    #[test]
    fn test_create() {
        init_debug_log();
        let mut bybit = Bybit::new(false);
        assert!(!bybit.get_enable_order_feature());

        bybit.set_enable_order_with_my_own_risk(true);
        assert!(bybit.get_enable_order_feature());
    }

    #[ignore = "requires exchange API keys and network access"]
    #[test]
    fn test_limit_order() {
        init_debug_log();
        let mut bybit = Bybit::new(false);
        let config = BybitConfig::BTCUSDT();

        let rec = bybit.limit_order(&config, "Buy", dec![45000.0], dec![0.001], None);
        println!("{:?}", rec);
        assert!(rec.is_err()); // first enable flag.

        bybit.set_enable_order_with_my_own_risk(true);
        let rec = bybit.limit_order(&config, "Buy", dec![45000.0], dec![0.001], None);
        println!("{:?}", rec);
        assert!(rec.is_ok()); // first enable flag.
    }

    #[ignore = "requires exchange API keys and network access"]
    #[test]
    fn test_market_order() {
        let mut bybit = Bybit::new(false);
        let config = BybitConfig::BTCUSDT();

        init_debug_log();

        let rec = bybit.market_order(&config, "Buy", dec![0.001], None);
        println!("{:?}", rec);
        assert!(rec.is_err()); // first enable flag.

        bybit.set_enable_order_with_my_own_risk(true);
        let rec = bybit.market_order(&config, "Buy", dec![0.001], None);
        println!("{:?}", rec);
        assert!(rec.is_ok()); // first enable flag.
    }

    #[ignore = "requires exchange API keys and network access"]
    #[test]
    fn test_cancel_order() -> anyhow::Result<()> {
        let mut bybit = Bybit::new(false);
        let config = BybitConfig::BTCUSDT();

        bybit.set_enable_order_with_my_own_risk(true);
        let rec = bybit.limit_order(&config, "Buy", dec![45000.0], dec![0.001], None)?;

        let order_id = rec[0].order_id.clone();

        let rec = bybit.cancel_order(&config, &order_id)?;
        println!("{:?}", rec);

        Ok(())
    }

    #[ignore = "requires exchange API keys and network access"]
    #[test]
    fn test_get_open_orders() -> anyhow::Result<()> {
        let mut bybit = Bybit::new(false);
        let config = BybitConfig::BTCUSDT();

        let rec = bybit.get_open_orders(&config)?;
        println!("{:?}", rec);

        Ok(())
    }

    #[ignore = "requires exchange API keys and network access"]
    #[test]
    fn test_get_account() {
        let mut bybit = Bybit::new(false);
        let config = BybitConfig::BTCUSDT();

        let rec = bybit.get_account();
        println!("{:?}", rec);
        assert!(rec.is_ok());
    }
}

#[cfg(test)]
mod market_test {
    use rbot_lib::common::init_debug_log;
    use serde_json::ser;

    use crate::BybitConfig;

    #[test]
    fn test_create() {
        use super::*;

        init_debug_log();
        let server_config = BybitServerConfig::new(false);
        let market_config = BybitConfig::BTCUSDT();

        let market = BybitMarket::new(&server_config, &market_config);
    }

    #[ignore]
    #[test]
    fn test_download_archive() {
        use super::*;
        let server_config = BybitServerConfig::new(false);
        let market_config = BybitConfig::BTCUSDT();

        init_debug_log();
        let mut market = BybitMarket::new(&server_config, &market_config);

        let rec = market._download_archive(3, false, true);
        assert!(rec.is_ok());
    }

    #[ignore]
    #[test]
    fn test_download_latest() {
        use super::*;
        let server_config = BybitServerConfig::new(false);
        let market_config = BybitConfig::BTCUSDT();

        let mut market = BybitMarket::new(&server_config, &market_config);

        let rec = market._download_latest(true);
        assert!(rec.is_ok());
    }

    #[test]
    fn test_download_range() {
        use super::*;

        init_debug_log();

        let server_config = BybitServerConfig::new(false);
        let market_config = BybitConfig::BTCUSDT();

        let mut market = BybitMarket::new(&server_config, &market_config);

        market._download_range(0, 0, true);
    }

    #[test]
    fn test_enable_order_feature() {
        use super::*;

        init_debug_log();

        let mut server = Bybit::new(false);

        assert!(!server.get_enable_order_with_my_own_risk());

        server.set_enable_order_with_my_own_risk(true);
        assert!(server.get_enable_order_with_my_own_risk());
    }

    #[test]
    fn test_ohlcvv() {
        use super::*;

        init_debug_log();

        let server_config = BybitServerConfig::new(false);
        let market_config = BybitConfig::BTCUSDT();

        let mut market = BybitMarket::new(&server_config, &market_config);

        let ohlcv = market.ohlcv(0, 0, 60);
        println!("{:?}", ohlcv);

        let ohlcvv = market.ohlcvv(0, 0, 60);
        println!("{:?}", ohlcvv);
    }
}
