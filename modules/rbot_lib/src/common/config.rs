// Copyright(c) 2022-4. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

use super::{env_api_key, env_api_secret, get_market_config, get_server_config, list_exchange, list_symbols, SecretString};
use anyhow::anyhow;
use pyo3::{pyclass, pymethods, types::PyAnyMethods as _, Bound, PyAny, PyResult};
use rusqlite::ffi::SQLITE_LIMIT_FUNCTION_ARG;
use rust_decimal::{prelude::FromPrimitive, Decimal};
use rust_decimal_macros::dec;
use serde_derive::{Deserialize, Serialize};
use zip::read::Config;

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeConfig {
    exchange_name: String,
    production: bool,
    public_api: String,
    private_api: String, 
    public_ws: String,
    private_ws: String,
    history_web_base: String,
    api_key: SecretString,
    api_secret: SecretString,
}

#[pymethods]
impl ExchangeConfig {
    #[new]
    pub fn new(exchange_name: &str, production: bool, public_api: &str, private_api: &str,
        public_ws: &str, private_ws: &str, history_web_base: &str 
        ) -> Self {
        ExchangeConfig {
            exchange_name: exchange_name.to_string(),
            production,
            public_api: public_api.to_string(),
            private_api: private_api.to_string(),
            public_ws: public_ws.to_string(),
            private_ws:private_ws.to_string(),
            history_web_base: history_web_base.to_string(),
            api_key: SecretString::new(&env_api_key(exchange_name, production)),
            api_secret: SecretString::new(&env_api_secret(exchange_name, production))
        }
    }

    #[staticmethod]
    #[pyo3 (signature=(exchange_name, production=true))]
    pub fn open(exchange_name: &str, production: bool) -> anyhow::Result<ExchangeConfig> {
        get_server_config(exchange_name, production)
    }

    #[staticmethod]
    pub fn open_exchange_market(exchange_name: &str, symbol: &str) -> anyhow::Result<MarketConfig> {
        get_market_config(exchange_name, symbol)
    }

    #[classattr]
    pub fn exchanges() -> anyhow::Result<Vec<String>> {
        list_exchange()
    }

    #[getter]
    pub fn get_symbols(&self) -> anyhow::Result<Vec<String>> {
        list_symbols(&self.exchange_name)
    }

    #[getter]
    pub fn get_markets(&self) -> anyhow::Result<Vec<MarketConfig>> {
        super::catalog_markets(&self.exchange_name, None, false)
    }

    pub fn open_market(&self, symbol: &str) -> anyhow::Result<MarketConfig>{
        get_market_config(&self.exchange_name, symbol)
    }

    pub fn get_exchange_name(&self) -> String {
        self.exchange_name.to_string()
    }

    pub fn is_production(&self) -> bool {
        self.production
    }

    pub fn get_public_api(&self) -> String {
        self.public_api.clone()
    }

    pub fn get_private_api(&self) -> String {
        self.private_api.clone()
    }

    pub fn get_public_ws_server(&self) -> String {
        self.public_ws.clone()
    }

    pub fn get_private_ws_server(&self) -> String {
        self.private_ws.clone()
    }

    pub fn get_historical_web_base(&self) -> String {
        self.history_web_base.clone()
    }

    pub fn get_api_key(&self) -> SecretString {
        self.api_key.clone()
    }

    pub fn get_api_secret(&self) -> SecretString {
        self.api_secret.clone()
    }

    pub fn __repr__(&self) -> PyResult<String> {
        let repr = serde_json::to_string(&self).unwrap();
        Ok(repr)
    }
}

#[pyclass(eq, eq_int, from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum FeeType {
    Home,
    Foreign,
    Both,
}

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MarketConfig {
    #[pyo3(get)]
    pub unified_symbol: String,
    #[pyo3(set)]
    pub exchange_name: String,
    #[pyo3(set, get)]
    pub trade_category: String,
    #[pyo3(set, get)]
    pub trade_symbol: String,


    #[pyo3(set)]
    pub fee_type: FeeType,

    #[pyo3(set)]
    pub home_currency: String,

    #[pyo3(set)]
    pub foreign_currency: String,

    #[pyo3(get)]
    pub quote_currency: String,

    #[pyo3(get)]
    pub settle_currency: String,

    pub price_unit: Decimal,
    pub size_unit: Decimal,

    #[pyo3(get)]
    pub min_size: Decimal,
    #[serde(default)]
    #[pyo3(get)]
    pub min_cost: Option<Decimal>,
    #[serde(default)]
    #[pyo3(get)]
    pub contract_size: Option<Decimal>,
    /// Significant figures allowed in a limit price, on top of `price_unit`
    /// (Hyperliquid: 5). Integer prices are always allowed. `None` means
    /// only `price_unit` applies.
    #[serde(default)]
    #[pyo3(get)]
    pub price_sig_figs: Option<u32>,
    #[serde(default)]
    #[pyo3(get)]
    pub active: Option<bool>,

    pub maker_fee: Decimal,
    pub taker_fee: Decimal,

    #[pyo3(set)]
    pub market_order_price_slip: Decimal,
}

fn round(unit: Decimal, value: Decimal) -> anyhow::Result<Decimal> {
    anyhow::ensure!(unit > Decimal::ZERO && value > Decimal::ZERO,
        "value and unit must be positive, got value={value}, unit={unit}");
    let remainder = value.checked_rem(unit).ok_or_else(|| anyhow!("invalid unit={unit}"))?;
    let rounded = value - remainder;
    anyhow::ensure!(rounded > Decimal::ZERO, "value={value} below unit={unit}");
    Ok(rounded)
}

#[pymethods]
impl MarketConfig {
    pub fn __repr__(&self) -> String {
        serde_json::to_string(&self).unwrap()
    }

    pub fn __str__(&self) -> String {
        self.__repr__()
    }

    pub fn validate_limit_order(&self, side: &str, price: Decimal, size: Decimal) -> PyResult<()> {
        self.check_limit(side.into(), price, size)
            .map_err(|e| super::OrderValidationError::new_err(e.to_string()))
    }

    pub fn validate_market_order(&self, side: &str, size: Decimal, reference_price: Decimal) -> PyResult<()> {
        self.check_size(side.into(), size).and_then(|_| self.check_cost(reference_price, size))
            .map_err(|e| super::OrderValidationError::new_err(e.to_string()))
    }

    /// Rounds down to `price_unit` and, when set, to `price_sig_figs`.
    pub fn round_price(&self, price: Decimal) -> anyhow::Result<Decimal> {
        let rounded = round(self.price_unit, price)?;
        match self.sig_fig_step(rounded) {
            // Valid prices are multiples of both steps, i.e. of their LCM.
            // Rounding down never raises the leading digit, so the result
            // still fits the (same or finer) step at its own magnitude.
            Some(step) => round(decimal_lcm(self.price_unit, step), rounded),
            None => Ok(rounded),
        }
    }

    pub fn round_size(&self, size: Decimal) -> anyhow::Result<Decimal> {
        let size = round(self.size_unit, size)?;

        if self.min_size != dec![0.0] && size < self.min_size {
            return Err(anyhow!("below min size size={}, min_size={}", size, self.min_size));
        }

        Ok(size)
    }

    #[new]
    pub fn new(
        unified_symbol: &str,

        exchange_name: &str,
        trade_category: &str,
        trade_symbol: &str,

        foreign_currency: &str,
        home_currency: &str,
        quote_currency: &str,
        settle_currency: &str,
    
        price_unit: f64,
        size_unit: f64,
        min_size: f64,

        maker_fee: f64,
        taker_fee: f64,
        fee_type: FeeType,
    ) -> Self {
        let maker_fee = Decimal::from_f64(maker_fee).unwrap();
        let taker_fee = Decimal::from_f64(taker_fee).unwrap();

        let price_unit = Decimal::from_f64(price_unit).unwrap();
        let size_unit =  Decimal::from_f64(size_unit).unwrap();

        let min_size = Decimal::from_f64(min_size).unwrap();

        Self {
            unified_symbol: unified_symbol.to_string(),
            exchange_name:exchange_name.to_string(),
            trade_category:trade_category.to_string(),
            trade_symbol:trade_symbol.to_string(),
            price_unit,
            size_unit,
            min_size,
            min_cost: None,
            contract_size: None,
            price_sig_figs: None,
            active: None,
            maker_fee,
            taker_fee,
            fee_type,
            home_currency:home_currency.to_string(),
            foreign_currency:foreign_currency.to_string(),
            quote_currency:quote_currency.to_string(),
            settle_currency:settle_currency.to_string(), 
            market_order_price_slip: price_unit * dec![2.0]
        }
    }

    #[setter]
    pub fn set_price_unit(&mut self, unit: f64) {
        self.price_unit = Decimal::from_f64(unit).unwrap();
    }

    #[getter]
    pub fn get_price_unit(&self) -> Decimal {
        self.price_unit
    }

    #[setter]
    pub fn set_size_unit(&mut self, unit: f64) {
        self.size_unit = Decimal::from_f64(unit).unwrap();
    }

    #[getter]
    pub fn get_size_unit(&self) -> Decimal {
        self.size_unit
    }

    #[setter]
    pub fn set_maker_fee(&mut self, fee: f64) {
        self.maker_fee = Decimal::from_f64(fee).unwrap();
    }

    #[getter]
    pub fn get_maker_fee(&mut self) -> Decimal {
        self.maker_fee
    }

    #[setter]
    pub fn set_taker_fee(&mut self, fee: f64) {
        self.taker_fee = Decimal::from_f64(fee).unwrap();
    }

    #[getter]
    pub fn get_taker_fee(&mut self) -> Decimal {
        self.taker_fee
    }

    pub fn key_string(&self, production: bool) -> String {
        if production {
            format!(
                "{}/{}/{}",
                self.exchange_name, self.trade_category, self.trade_symbol
            )
        } else {
            format!(
                "{}/{}/{}/test",
                self.exchange_name, self.trade_category, self.trade_symbol
            )
        }
    }

    fn __eq__(&self, other: &Bound<Self>) -> PyResult<bool> {
        let other = other
            .extract::<MarketConfig>()
            .expect("Expected MarketConfig");
        Ok(self.eq(&other))
    }
}

impl MarketConfig {
    /// Smallest price step allowed by `price_sig_figs` at this price, or
    /// `None` when the rule is off. Capped at 1 because integer prices are
    /// always valid.
    pub fn sig_fig_step(&self, price: Decimal) -> Option<Decimal> {
        let figures = i64::from(self.price_sig_figs.filter(|n| *n > 0)?);
        if price <= Decimal::ZERO {
            return None;
        }
        // Exponent of the leading digit: 1234.5 -> 3, 0.0012 -> -3.
        let mut exponent: i64 = 0;
        let mut value = price;
        while value >= Decimal::TEN {
            value /= Decimal::TEN;
            exponent += 1;
        }
        while value < Decimal::ONE {
            value *= Decimal::TEN;
            exponent -= 1;
        }
        let step_exponent = exponent - figures + 1;
        if step_exponent >= 0 {
            return Some(Decimal::ONE);
        }
        let scale = u32::try_from(-step_exponent).ok().filter(|s| *s <= 28)?;
        Some(Decimal::new(1, scale))
    }
}

/// Least common multiple of two positive decimals, e.g. lcm(0.07, 0.1) = 0.7.
/// Falls back to the product if the exact value does not fit.
fn decimal_lcm(a: Decimal, b: Decimal) -> Decimal {
    let scale = a.scale().max(b.scale());
    let (mut x, mut y) = (a, b);
    x.rescale(scale);
    y.rescale(scale);
    let (m, n) = (x.mantissa().abs(), y.mantissa().abs());
    if m == 0 || n == 0 {
        return a.max(b);
    }
    let (mut p, mut q) = (m, n);
    while q != 0 {
        (p, q) = (q, p % q);
    }
    (m / p)
        .checked_mul(n)
        .and_then(|l| Decimal::try_from_i128_with_scale(l, scale).ok())
        .map(|l| l.normalize())
        .unwrap_or(a * b)
}

impl Default for MarketConfig {
    fn default() -> Self {
        MarketConfig::new(
            "default_unified_symbol",
            "default_exchange",
            "default_trade_category",
            "default_trade_symbol",
            "default_foreign_currency",
            "default_home_currency",
            "default_quote",
            "default_settle_currency",
            0.01,
            0.01,
            0.1,
            0.0,
            0.0,
            FeeType::Home,
        )
    }
}

#[cfg(test)]
mod test_market_config {
    use rust_decimal_macros::dec;

    use crate::common::init_debug_log;

    use super::MarketConfig;

    #[test]
    fn round_price() -> anyhow::Result<()> {
        let mut config = MarketConfig::default();
        config.price_unit = dec![0.5];

        let price = dec![0.51];
        let round = config.round_price(price)?;
        assert_eq!(round, dec![0.5]);

        let price = dec![0.6];
        let round = config.round_price(price)?;
        assert_eq!(round, dec![0.5]);

        Ok(())
    }

    #[test]
    fn round_price_with_sig_figs() -> anyhow::Result<()> {
        // Hyperliquid perps with szDecimals = 0: 6 decimals, 5 figures.
        let mut config = MarketConfig {
            price_unit: dec![0.000001],
            price_sig_figs: Some(5),
            ..Default::default()
        };

        assert_eq!(config.round_price(dec![1234.56])?, dec![1234.5]);
        assert_eq!(config.round_price(dec![123456.7])?, dec![123456]);
        assert_eq!(config.round_price(dec![0.0012345])?, dec![0.001234]);
        assert_eq!(config.round_price(dec![1.000049])?, dec![1.0000]);

        assert_eq!(config.sig_fig_step(dec![95000.5]), Some(dec![1]));
        assert_eq!(config.sig_fig_step(dec![3421.55]), Some(dec![0.1]));
        assert_eq!(config.sig_fig_step(dec![0]), None);

        let side = crate::common::OrderSide::Buy;
        config.size_unit = dec![0.001];
        config.min_size = dec![0.001];
        assert!(config.check_limit(side, dec![1234.5], dec![0.001]).is_ok());
        assert!(config.check_limit(side, dec![123456], dec![0.001]).is_ok());
        let err = config.check_limit(side, dec![1234.56], dec![0.001]).unwrap_err();
        assert!(err.to_string().contains("significant figures"), "{err}");

        // A tick that is not a power of ten: the result must satisfy both.
        config.price_unit = dec![0.07];
        let rounded = config.round_price(dec![1234.56])?;
        assert_eq!(rounded, dec![1234.1]);
        assert!(config.check_limit(side, rounded, dec![0.001]).is_ok());
        config.price_unit = dec![0.03];
        config.price_sig_figs = Some(3);
        let rounded = config.round_price(dec![12.48])?;
        assert_eq!(rounded, dec![12.3]);
        assert!(config.check_limit(side, rounded, dec![0.001]).is_ok());

        // Huge settings must not wrap around and tighten the rule.
        config.price_unit = dec![0.01];
        config.price_sig_figs = Some(u32::MAX);
        assert_eq!(config.round_price(dec![1.23])?, dec![1.23]);
        assert!(config.check_limit(side, dec![1.23], dec![0.001]).is_ok());

        config.price_unit = dec![0.000001];
        config.price_sig_figs = None;
        assert_eq!(config.round_price(dec![1234.567891])?, dec![1234.567891]);
        assert!(config.check_limit(side, dec![1234.56], dec![0.001]).is_ok());
        Ok(())
    }

    #[test]
    fn round_size() -> anyhow::Result<()> {
        init_debug_log();
        let mut config = MarketConfig::default();
        config.size_unit = dec![0.001];

        // when trunc into zero, receive err.
        let size = dec![0.0001];
        let round = config.round_size(size);
        assert!(round.is_err());

        let size = dec![0.11];
        let round = config.round_size(size)?;
        assert_eq!(round, dec![0.11]);

        Ok(())
    }

    #[test]
    fn test_price_size_unit() {
        let mut config = MarketConfig::default();

        config.set_price_unit(0.123);
        assert_eq!(config.get_price_unit(), dec![0.123]);

        config.set_size_unit(1.23);
        assert_eq!(config.get_size_unit(), dec![1.23]);
    }
}
