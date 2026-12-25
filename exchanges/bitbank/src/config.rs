use pyo3::prelude::*;
use rbot_lib::common::{ExchangeConfig, MarketConfig};

#[pyclass]
pub struct BitbankConfig {}

#[pymethods]
impl BitbankConfig {
    #[new]
    pub fn new() -> Self {
        BitbankConfig {}
    }

    #[classattr]
    #[allow(non_snake_case)] // named after the market, and visible as a class attribute
    pub fn BTCJPY() -> MarketConfig {
        ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY").unwrap()
    }
} 