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

/// Hyperliquid exchange. Orders, account and the user stream are enabled
/// on testnet (`Hyperliquid(False)`); on mainnet they stay unverified and
/// fail before any request is sent.
#[pyclass]
pub struct Hyperliquid {
    enable_order: bool,
    server_config: ExchangeConfig,
    user_handler: Option<rbot_market::ManagedStream>,
    user_feed: rbot_lib::common::UserFeed,
    user_state: crate::ws::SharedUserStreamState,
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
            user_state: Default::default(),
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

    async fn connect_user_stream(&mut self, _: rbot_market::StreamDispatch) -> anyhow::Result<()> {
        rbot_market::managed_user_stream!(self, crate::HyperliquidPrivateWsClient, user_state)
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

#[cfg(test)]
mod user_stream_test {
    use super::*;
    use futures::{SinkExt, StreamExt};
    use rbot_lib::common::{MarketMessage, OrderStatus, UserSubscription};
    use serde_json::{json, Value};
    use std::time::Duration;
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::Message;

    /// Private stream server. A first connection sends `filled` without its
    /// fill and drops; the reconnect replays the fill as a snapshot.
    async fn serve() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut connections = 0;
            while let Ok((socket, _)) = listener.accept().await {
                connections += 1;
                // The test opens both streams before either one retries.
                let first = connections <= 2;
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                    for _ in 0..2 {
                        let request: Value = serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
                        let ack = json!({"channel": "subscriptionResponse", "data": request});
                        ws.send(Message::Text(ack.to_string().into())).await.unwrap();
                    }
                    let event = if first {
                        json!({"channel": "orderUpdates", "data": [{"order": {"coin": "BTC", "side": "B", "limitPx": "100", "sz": "0", "oid": 9, "timestamp": 1000_i64, "origSz": "1"}, "status": "filled", "statusTimestamp": 2000_i64}]})
                    } else {
                        json!({"channel": "userFills", "data": {"isSnapshot": true, "user": "0xabc", "fills": [{"coin": "BTC", "px": "100", "sz": "1", "oid": 9, "crossed": false, "fee": "0.01", "tid": 1, "feeToken": "USDC"}]}})
                    };
                    ws.send(Message::Text(event.to_string().into())).await.unwrap();
                    if first {
                        let _ = ws.close(None).await;
                    }
                    while let Some(Ok(_)) = ws.next().await {}
                });
            }
        });
        url
    }

    /// A testnet exchange with a made-up account that connects to `url`.
    fn exchange(url: &str) -> (Hyperliquid, UserSubscription) {
        let mut exchange = Hyperliquid::new(false).unwrap();
        let mut server = serde_json::to_value(&exchange.server_config).unwrap();
        server["private_ws"] = json!(url);
        // Made-up values: the stream needs an address, never a real key.
        let (address, wallet) = ("0xabc", "unused");
        server["api_key"] = json!({"secret": address});
        server["api_secret"] = json!({"secret": wallet});
        exchange.server_config = serde_json::from_value(server).unwrap();
        let market = generate_market_config(HYPERLIQUID, "BTC/USDC:USDC").unwrap();
        let orders = exchange.user_feed.subscribe(&market);
        (exchange, orders)
    }

    #[tokio::test]
    async fn every_stream_of_an_account_settles_its_orders_after_a_reconnect() {
        let url = serve().await;
        let (mut a, a_orders) = exchange(&url);
        let (mut b, b_orders) = exchange(&url);
        a.async_start_user_stream().await.unwrap();
        b.async_start_user_stream().await.unwrap();
        for (name, orders) in [("a", a_orders), ("b", b_orders)] {
            let message = timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(message) = orders.receiver.try_recv() {
                        return message;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("stream {name} never got the filled order"));
            let MarketMessage::Order(order) = message else { panic!("{message:?}") };
            assert_eq!((order.status, order.execute_size, order.execute_price), (OrderStatus::Filled, Decimal::ONE, Decimal::ONE_HUNDRED));
        }
    }
}
