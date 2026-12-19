use rbot_lib::{
    common::{ExchangeConfig, MarketConfig, Order},
    net::{Capabilities, RestApi},
};

const EXCHANGE: &str = "bitbank";
const SYMBOL: &str = "BTC/JPY";
const CLIENT_IDS: bool = false;
const FIXTURE: &str = include_str!("../tests/orders.json");

fn capabilities(server: &ExchangeConfig, config: Option<&MarketConfig>) -> Capabilities {
    crate::rest::BitbankRestApi::new(server).capabilities(config)
}

fn decode(_config: &MarketConfig, raw: serde_json::Value) -> anyhow::Result<Order> {
    let response: crate::message::BitbankOrder = serde_json::from_value(raw)?;
    Ok(response.into())
}

#[path = "../../tests/order_contract.rs"]
mod suite;
