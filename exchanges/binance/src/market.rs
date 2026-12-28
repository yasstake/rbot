// Copyright(c) 2022-2024. yasstake. All rights reserved.

use std::sync::{Arc, Mutex, RwLock};

use pyo3_polars::PyDataFrame;
use rbot_blockon::BLOCK_ON;
use rbot_lib::common::{AccountCoins, ExchangeConfig, Trade, DAYS, FLOOR_DAY};
use rbot_lib::common::BoardItem;
use rbot_lib::common::MarketConfig;
use rbot_lib::common::MarketStream;
use rbot_lib::common::MicroSec;
use rbot_lib::common::Order;
use rbot_lib::common::OrderBook;
use rbot_lib::common::NOW;
use rbot_lib::db::TradeDataFrame;
use rbot_lib::net::WebSocketClient as _;
use rust_decimal::Decimal;
// Copyright(c) 2022-2024. yasstake. All rights reserved.


// use rbot_market::OrderInterface;
use rbot_market::{generate_market_config, MarketImpl};
use rbot_market::OrderInterfaceImpl;
// use rbot_market::MarketInterface;

use crate::{BinancePrivateWsClient, BINANCE_BOARD_DEPTH};
use crate::BinancePublicWsClient;
use crate::BinanceRestApi;
use crate::BinanceServerConfig;

use pyo3::prelude::*;

use anyhow::anyhow;

pub const BINANCE:&str = "BINANCE";

#[pyclass]
pub struct Binance {
    production: bool,
    enable_order: bool,
    server_config: ExchangeConfig,
    user_handler: Option<rbot_market::ManagedStream>,
    user_feed: rbot_lib::common::UserFeed,
    api: BinanceRestApi,
}

rbot_market::python_exchange! { Binance,
    #[new]
    #[pyo3(signature = (production=false))]
    pub fn new(production: bool) -> Self {
        let server_config = BinanceServerConfig::new(production);

        let api = BinanceRestApi::new(&server_config);

        Self {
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

    pub fn open_market(&self, symbol: &str) -> anyhow::Result<BinanceMarket> {
        let config = generate_market_config(&self.server_config.get_exchange_name(), symbol)?;
        
        if config.trade_category != "spot"{
            return Err(anyhow!{"not supported trade category {:?}", config.trade_category});
        }


        Ok(BinanceMarket::new(&self.server_config, &config))
    }

    /// Record the public order book into `folder`. Not public: for the `rbot-ai` commands.
    #[pyo3(signature = (symbol, folder, seconds, note=None))]
    fn _capture_board(&self, py: Python, symbol: &str, folder: std::path::PathBuf, seconds: u64, note: Option<String>) -> anyhow::Result<String> {
        rbot_market::run_capture::<crate::BinanceBoardFeed>(py, &self.api, symbol, &folder, seconds, note)
    }

    pub fn __str__(&self) -> String {
        format!(
            "{{production: {}, enable_order: {}, server_config: {:?} }}",
            self.production, self.enable_order, self.server_config
        )
    }
}

impl OrderInterfaceImpl<BinanceRestApi> for Binance {
    fn get_restapi(&self) -> &BinanceRestApi {
        &self.api
    }

    fn set_enable_order_feature(&mut self, enable_order: bool) {
        self.enable_order = enable_order;
    }

    fn get_enable_order_feature(&self) -> bool {
        self.enable_order
    }

    async fn connect_user_stream(&mut self, _: rbot_market::StreamDispatch) -> anyhow::Result<()> {
        rbot_market::managed_user_stream!(self, BinancePrivateWsClient)
    }
    
}

#[pyclass]
pub struct BinanceMarket {
    server_config: ExchangeConfig,
    config: MarketConfig,
    api: BinanceRestApi,
    pub db: Arc<Mutex<TradeDataFrame>>,
    pub board: Arc<RwLock<OrderBook>>,
    pub public_handler: Option<rbot_market::ManagedStream>,
}

rbot_market::python_market! { BinanceMarket, BinancePublicWsClient,
    #[new]
    pub fn new(server_config: &ExchangeConfig, config: &MarketConfig) -> Self {
        log::debug!("open market BinanceMarket::new");
        BLOCK_ON(async { Self::async_new(server_config, config).await.unwrap() })
    }
}

rbot_market::market_adapter! { BinanceMarket, BinanceRestApi, BinancePublicWsClient, BINANCE_BOARD_DEPTH, InclusiveRange,
    fn backfill_start(&self, time_from: MicroSec) -> MicroSec {
        if time_from == 0 || time_from < NOW() - DAYS(2) {
            FLOOR_DAY(NOW() - DAYS(1))
        } else {
            time_from
        }
    }
}

#[cfg(test)]
mod binance_market_test {
    use std::thread::sleep;

    use rbot_lib::common::init_debug_log;

    use crate::BinanceConfig;

    #[ignore = "requires network access to a live exchange"]
    #[test]
    fn test_down_load_latest() {
        init_debug_log();
        use super::*;
        let server_config = BinanceServerConfig::new(true);
        let config = BinanceConfig::BTCUSDT();

        let mut market = BinanceMarket::new(&server_config, &config);

        log::debug!("market build complete");

        let r = market._download_latest(true);

        assert!(r.is_ok());
        log::debug!("download {:?}", r);

        sleep(std::time::Duration::from_secs(5));
    }

}

#[cfg(test)]
mod test_market_impl {
    use rbot_lib::common::init_debug_log;

    use crate::BinanceConfig;

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_async_download_latest() -> anyhow::Result<()> {
        use super::*;
        init_debug_log();

        let server = BinanceServerConfig::new(true);
        let market_config = BinanceConfig::BTCUSDT();

        //let binance = Binance::new(true);

        let mut market = BinanceMarket::async_new(&server, &market_config).await?;
        //let mut market = binance.open_market(&market_config);

        let rec = market.async_download_latest(true).await.unwrap();

        assert!(rec.0 > 0);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[test]
    fn test_download_latest() {
        init_debug_log();
        use super::*;
        let server = BinanceServerConfig::new(true);
        let market_config = BinanceConfig::BTCUSDT();

        let mut market = BinanceMarket::new(&server, &market_config);

        let rec = market._download_latest(true).unwrap();
        assert!(rec.0 > 0);
    }

    #[ignore = "requires network access to a live exchange"]
    #[test]
    fn test_download() {
        init_debug_log();
        use super::*;
        let server = BinanceServerConfig::new(true);
        let market_config = BinanceConfig::BTCUSDT();

        let mut market = BinanceMarket::new(&server, &market_config);

        market.download(3, false, false, false, false, true).unwrap();
    }

    #[ignore = "requires network access to a live exchange"]
    #[test]
    fn test_download_archive() {
        init_debug_log();
        use super::*;
        let server = BinanceServerConfig::new(true);
        let market_config = BinanceConfig::BTCUSDT();

        let mut market = BinanceMarket::new(&server, &market_config);

        market._download_archive(3, false, true).unwrap();

        let trades = market._select_archive_trades(0, 0);

        println!("{:?}", trades);
    }


    use rust_decimal_macros::dec;

    #[ignore = "places a real order; run manually with RBOT_ALLOW_LIVE_ORDERS=1"]
    #[test]
    fn test_market_order() {
        if std::env::var("RBOT_ALLOW_LIVE_ORDERS").as_deref() != Ok("1") {
            eprintln!("skipped: set RBOT_ALLOW_LIVE_ORDERS=1 to place a real order");
            return;
        }
        init_debug_log();
        use super::*;
        // let server = BinanceServerConfig::new(true);
        let market_config = BinanceConfig::BTCUSDT();

        let mut binance = Binance::new(true);
        binance.enable_order = true;

        let rec = binance.market_order
            (&market_config, 
            "Buy", 
            dec![0.001],
            None);
        assert!(rec.is_ok());
    }


}
