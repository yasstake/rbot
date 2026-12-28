// Copyright(c) 2026. yasstake. All rights reserved.

use std::sync::{Arc, Mutex, RwLock};

use pyo3::prelude::*;
use pyo3_polars::PyDataFrame;
use rbot_blockon::BLOCK_ON;
use rbot_lib::common::{
    AccountCoins, BoardItem, ExchangeConfig, MarketConfig, MarketStream, MicroSec, Order,
    OrderBook, Trade, DAYS, NOW,
};
use rbot_lib::db::TradeDataFrame;
use rbot_lib::net::WebSocketClient as _;
use rbot_market::{generate_market_config, MarketImpl, OrderInterfaceImpl};
use rust_decimal::Decimal;

use crate::{HyperliquidPublicWsClient, HyperliquidRestApi, HYPERLIQUID, HYPERLIQUID_BOARD_DEPTH};

/// Hyperliquid exchange. Market data only for now: order methods are
/// declared unverified and fail before any request is sent.
#[pyclass]
pub struct Hyperliquid {
    enable_order: bool,
    server_config: ExchangeConfig,
    #[allow(dead_code)]
    user_handler: Option<rbot_market::ManagedStream>,
    user_feed: rbot_lib::common::UserFeed,
    api: HyperliquidRestApi,
}

rbot_market::python_exchange! { Hyperliquid,
    #[new]
    #[pyo3(signature = (production=false))]
    pub fn new(production: bool) -> anyhow::Result<Self> {
        let server_config = ExchangeConfig::open(HYPERLIQUID, production)?;
        let api = HyperliquidRestApi::new(&server_config);
        Ok(Self {
            enable_order: false,
            server_config,
            user_handler: None,
            user_feed: Default::default(),
            api,
        })
    }

    #[getter]
    fn get_production(&self) -> bool {
        self.server_config.is_production()
    }

    pub fn open_market(&self, symbol: &str) -> anyhow::Result<HyperliquidMarket> {
        let config = generate_market_config(&self.server_config.get_exchange_name(), symbol)?;
        Ok(HyperliquidMarket::new(&self.server_config, &config))
    }

    /// Record the public order book into `folder`. Not public: for the `rbot-ai` commands.
    #[pyo3(signature = (symbol, folder, seconds, note=None))]
    fn _capture_board(&self, py: Python, symbol: &str, folder: std::path::PathBuf, seconds: u64, note: Option<String>) -> anyhow::Result<String> {
        rbot_market::run_capture::<crate::HyperliquidBoardFeed>(py, &self.api, symbol, &folder, seconds, note)
    }

    pub fn __str__(&self) -> String {
        format!(
            "{{production: {}, enable_order: {}, server_config: {:?} }}",
            self.server_config.is_production(), self.enable_order, self.server_config
        )
    }
}

impl OrderInterfaceImpl<HyperliquidRestApi> for Hyperliquid {
    fn get_restapi(&self) -> &HyperliquidRestApi {
        &self.api
    }

    fn set_enable_order_feature(&mut self, enable_order: bool) {
        self.enable_order = enable_order;
    }

    fn get_enable_order_feature(&self) -> bool {
        self.enable_order
    }
}

#[pyclass]
pub struct HyperliquidMarket {
    server_config: ExchangeConfig,
    config: MarketConfig,
    api: HyperliquidRestApi,
    pub db: Arc<Mutex<TradeDataFrame>>,
    pub board: Arc<RwLock<OrderBook>>,
    pub public_handler: Option<rbot_market::ManagedStream>,
}

rbot_market::python_market! { HyperliquidMarket, HyperliquidPublicWsClient,
    #[new]
    pub fn new(server_config: &ExchangeConfig, config: &MarketConfig) -> Self {
        BLOCK_ON(async { Self::async_new(server_config, config).await.unwrap() })
    }

    /// Build archive days from Hyperliquid node fill files that the user
    /// downloaded from `s3://hl-mainnet-node-data` (requester pays). `path` is
    /// one file or a directory read recursively; `.lz4` files are decompressed.
    /// Returns one report per UTC day, as `archive_recorded` does.
    #[pyo3(signature = (path, *, force=false, allow_partial=false))]
    pub fn import_node_fills(
        &mut self,
        path: std::path::PathBuf,
        force: bool,
        allow_partial: bool,
    ) -> anyhow::Result<Vec<rbot_lib::db::DayReport>> {
        let mut reader = crate::node_fills::NodeFillReader::new(&self.config.trade_symbol);
        let files = crate::node_fills::node_fill_files(&path)?;
        anyhow::ensure!(!files.is_empty(), "no node fill files under {}", path.display());
        for file in files {
            reader.add_file(&file)?;
        }
        let mut archive = self.db.lock().map_err(|_| anyhow::anyhow!("db get lock error"))?.get_archive();
        let reports = archive.write_local_trades(reader.into_trades(), force, allow_partial)?;
        self.db.lock().map_err(|_| anyhow::anyhow!("db get lock error"))?.set_archive(archive);
        Ok(reports)
    }
}

rbot_market::market_adapter! { HyperliquidMarket, HyperliquidRestApi, HyperliquidPublicWsClient, HYPERLIQUID_BOARD_DEPTH, StreamSnapshot,
    // Only the latest 5000 one-minute candles exist (about 3.5 days).
    fn backfill_start(&self, time_from: MicroSec) -> MicroSec {
        let oldest = NOW() - DAYS(3);
        if time_from < oldest { oldest } else { time_from }
    }
}
