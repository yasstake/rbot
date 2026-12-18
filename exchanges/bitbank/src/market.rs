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
use rbot_market::{generate_market_config, MarketImpl};
use rbot_market::OrderInterfaceImpl;
use rust_decimal::Decimal;
use tokio::task::JoinHandle;

use crate::{BitbankPrivateStreamClient, BitbankPublicWsClient, BitbankRestApi, BITBANK_BOARD_DEPTH};

use pyo3::prelude::*;

pub const BITBANK: &str = "BITBANK";

#[pyclass]
pub struct Bitbank {
    production: bool,
    enable_order: bool,
    server_config: ExchangeConfig,
    #[allow(dead_code)]
    user_handler: Option<JoinHandle<()>>,
    api: BitbankRestApi,
}

rbot_market::python_exchange! { Bitbank,
    #[new]
    #[pyo3(signature = (production=false))]
    pub fn new(production: bool) -> Self {
        let server_config = ExchangeConfig::new(
            BITBANK,
            production,
            "https://public.bitbank.cc",
            "https://api.bitbank.cc",
            "wss://stream.bitbank.cc/socket.io/?EIO=3&transport=websocket", // Bitbank doesn't have public websocket
            "", // Bitbank doesn't have private websocket
            "",
        );

        let api = BitbankRestApi::new(&server_config);

        Self {
            production,
            enable_order: false,
            server_config,
            user_handler: None,
            api,
        }
    }

    #[getter]
    fn get_production(&self) -> bool {
        self.server_config.is_production()
    }

    pub fn open_market(&self, symbol: &str) -> anyhow::Result<BitbankMarket> {
        let config = generate_market_config(&self.server_config.get_exchange_name(), symbol)?;

        Ok(BitbankMarket::new(&self.server_config, &config))
    }

    pub fn __str__(&self) -> String {
        format!(
            "{{production: {}, enable_order: {}, server_config: {:?} }}",
            self.production, self.enable_order, self.server_config
        )
    }
}

impl OrderInterfaceImpl<BitbankRestApi> for Bitbank {
    fn get_restapi(&self) -> &BitbankRestApi {
        &self.api
    }

    fn set_enable_order_feature(&mut self, enable_order: bool) {
        self.enable_order = enable_order;
    }

    fn get_enable_order_feature(&self) -> bool {
        self.enable_order
    }

    async fn connect_user_stream(&mut self, _: rbot_market::StreamDispatch) -> anyhow::Result<()> {
        let exchange_name = BITBANK.to_string();
        let server_config = self.server_config.clone();

        self.user_handler = Some(tokio::task::spawn(async move {
            let mut ws = BitbankPrivateStreamClient::new(&server_config).await;

            rbot_market::publish_user_stream(exchange_name, ws.open_stream().await).await;
        }));

        Ok(())
    }
}


#[pyclass]
pub struct BitbankMarket {
    server_config: ExchangeConfig,
    config: MarketConfig,
    api: BitbankRestApi,
    pub db: Arc<Mutex<TradeDataFrame>>,
    pub board: Arc<RwLock<OrderBook>>,
    pub public_handler: Option<tokio::task::JoinHandle<()>>,
}

rbot_market::python_market! { BitbankMarket, BitbankPublicWsClient,
    #[new]
    pub fn new(server_config: &ExchangeConfig, config: &MarketConfig) -> Self {
        log::debug!("open market BitbankMarket::new");
        BLOCK_ON(async { Self::async_new(server_config, config).await.unwrap() })
    }
}

rbot_market::market_adapter! { BitbankMarket, BitbankRestApi, BitbankPublicWsClient, BITBANK_BOARD_DEPTH,
    fn backfill_start(&self, time_from: MicroSec) -> MicroSec {
        if time_from == 0 || time_from < NOW() - DAYS(2) {
            FLOOR_DAY(NOW() - DAYS(1))
        } else {
            time_from
        }
    }
}
