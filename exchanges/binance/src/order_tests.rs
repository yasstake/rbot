use rbot_lib::{
    common::{ExchangeConfig, MarketConfig, Order},
    net::{Capabilities, RestApi},
};

const EXCHANGE: &str = "binance";
const SYMBOL: &str = "BTC/USDT";
const CLIENT_IDS: bool = true;
const FIXTURE: &str = include_str!("../tests/orders.json");

fn capabilities(server: &ExchangeConfig, config: Option<&MarketConfig>) -> Capabilities {
    crate::rest::BinanceRestApi::new(server).capabilities(config)
}

fn decode(config: &MarketConfig, raw: serde_json::Value) -> anyhow::Result<Order> {
    let response: crate::message::BinanceOrderStatus = serde_json::from_value(raw)?;
    Ok(response.to_order(config))
}

#[path = "../../tests/order_contract.rs"]
mod suite;
