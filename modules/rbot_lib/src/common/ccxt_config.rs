use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{ExchangeConfig, FeeType, MarketConfig};

use anyhow::anyhow;
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

const EMBEDDED: &str = include_str!("exchange.json");
static CATALOG: LazyLock<Vec<ExchangeConfigJson>> =
    LazyLock::new(|| serde_json::from_str(EMBEDDED).expect("invalid embedded CCXT market catalog"));
static VERSION: LazyLock<String> = LazyLock::new(|| {
    Sha256::digest(EMBEDDED.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
});

pub fn catalog_version() -> &'static str {
    VERSION.as_str()
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ExchangeJson {
    exchange_name: String,
    production: bool,
    public_api: String,
    private_api: String,
    historical_web_base: String,
    public_ws_server: String,
    private_ws_server: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct MarketJson {
    symbol: String,           //  "BTC/USDT",
    exchange_name: String,    //  "bybit",
    trade_category: String,   //: "spot",
    trade_symbol: String,     //  "BTCUSDT",
    home_currency: String,    //  "USDT",
    foreign_currency: String, //  "BTC",
    quote_currency: String,   // "USDT"
    settle_currency: String,  // "USDT"
    size_unit: Decimal,       //  1e-06,
    active: Option<bool>,
    min_cost: Option<Decimal>,
    contract_size: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    price_sig_figs: Option<u32>,
    #[serde(default)]
    aliases: Vec<String>,
    min_size: Decimal,   //  "0.000048",
    price_unit: Decimal, //   0.01,
    maker_fee: Decimal,  //  0.001,
    taker_fee: Decimal,  //  0.001
}

#[derive(Serialize, Deserialize, Debug)]
struct Metadata {
    as_of: String,
    ccxt: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ExchangeConfigJson {
    catalog: Option<Metadata>,
    exchange: String,
    production: ExchangeJson,
    testnet: Option<ExchangeJson>,
    markets: Vec<MarketJson>,
}

fn get_exchange_config(exchange_name: &str) -> anyhow::Result<&'static ExchangeConfigJson> {
    let exchanges = CATALOG.iter();
    let exchange_name = exchange_name.to_lowercase();

    for exchange in exchanges {
        if exchange.exchange == exchange_name {
            return Ok(exchange);
        }
    }

    Err(anyhow!("unknown exchange {:?}", exchange_name))
}

pub fn get_server_config(exchange_name: &str, production: bool) -> anyhow::Result<ExchangeConfig> {
    let exchange_config = get_exchange_config(exchange_name)?;

    let exchange = if production {
        &exchange_config.production
    } else {
        if let Some(config) = &exchange_config.testnet {
            config
        } else {
            return Err(anyhow!("Exchange [] dose not have testnet"));
        }
    };

    Ok(ExchangeConfig::new(
        &exchange.exchange_name,
        exchange.production,
        &exchange.public_api,
        &exchange.private_api,
        &exchange.public_ws_server,
        &exchange.private_ws_server,
        &exchange.historical_web_base,
    ))
}

fn get_market_json(exchange_name: &str, symbol: &str) -> anyhow::Result<&'static MarketJson> {
    let symbol = symbol.trim();

    let exchange_config = get_exchange_config(exchange_name)?;

    for market in &exchange_config.markets {
        if market.symbol.eq_ignore_ascii_case(symbol)
            || market
                .aliases
                .iter()
                .any(|a| a.eq_ignore_ascii_case(symbol))
        {
            return Ok(market);
        }
    }

    Err(anyhow!(
        "not found market ({}) in exchange({})",
        symbol,
        exchange_name
    ))
}

fn get_market_json_by_native_symbol(
    exchange_name: &str,
    category: &str,
    native_symbol: &str,
) -> anyhow::Result<&'static MarketJson> {
    let native_symbol = native_symbol.trim().to_uppercase();

    let exchange_config = get_exchange_config(exchange_name)?;

    for market in &exchange_config.markets {
        if market.trade_category == category
            && market.trade_symbol.eq_ignore_ascii_case(&native_symbol)
        {
            return Ok(market);
        }
    }

    Err(anyhow!(
        "not found market ({}) in exchange({})",
        native_symbol,
        exchange_name
    ))
}

/// The native ID alone is ambiguous across spot and derivatives.
pub fn matches_ccxt_market(config: &MarketConfig) -> bool {
    get_market_json(&config.exchange_name, &config.unified_symbol).is_ok_and(|market| {
        market.symbol == config.unified_symbol
            && market.trade_category == config.trade_category
            && market.trade_symbol == config.trade_symbol
    })
}

impl MarketJson {
    fn config(&self, exchange_name: &str) -> MarketConfig {
        MarketConfig {
            unified_symbol: self.symbol.clone(),
            exchange_name: exchange_name.to_string(),
            trade_category: self.trade_category.clone(),
            trade_symbol: self.trade_symbol.clone(),
            foreign_currency: self.foreign_currency.clone(),
            home_currency: self.home_currency.clone(),
            quote_currency: self.quote_currency.clone(),
            settle_currency: self.settle_currency.clone(),
            price_unit: self.price_unit,
            size_unit: self.size_unit,
            min_size: self.min_size,
            min_cost: self.min_cost,
            contract_size: self.contract_size,
            price_sig_figs: self.price_sig_figs,
            active: self.active,
            maker_fee: self.maker_fee,
            taker_fee: self.taker_fee,
            fee_type: if self.settle_currency == self.foreign_currency {
                FeeType::Foreign
            } else {
                FeeType::Home
            },
            market_order_price_slip: self.price_unit * Decimal::TWO,
        }
    }
}

pub fn get_market_config(exchange_name: &str, symbol: &str) -> anyhow::Result<MarketConfig> {
    Ok(get_market_json(exchange_name, symbol)?.config(exchange_name))
}

pub fn get_market_config_by_native_symbol(
    exchange_name: &str,
    category: &str,
    native_symbol: &str,
) -> anyhow::Result<MarketConfig> {
    Ok(
        get_market_json_by_native_symbol(exchange_name, category, native_symbol)?
            .config(exchange_name),
    )
}

pub fn list_exchange() -> anyhow::Result<Vec<String>> {
    Ok(CATALOG.iter().map(|ex| ex.exchange.clone()).collect())
}

pub fn catalog_markets(
    exchange: &str,
    kind: Option<&str>,
    active_only: bool,
) -> anyhow::Result<Vec<MarketConfig>> {
    let exchange_config = get_exchange_config(exchange)?;
    let category = match kind {
        Some("swap") => Some("linear"),
        other => other,
    };
    Ok(exchange_config
        .markets
        .iter()
        .filter(|m| !active_only || m.active == Some(true))
        .filter(|m| category.is_none_or(|k| k == m.trade_category))
        .map(|m| m.config(exchange))
        .collect())
}

pub fn catalog_metadata(
    exchange: &str,
) -> anyhow::Result<(Option<String>, Option<String>, usize, usize)> {
    let entry = get_exchange_config(exchange)?;
    let meta = entry.catalog.as_ref();
    Ok((
        meta.map(|m| m.as_of.clone()),
        meta.map(|m| m.ccxt.clone()),
        entry.markets.len(),
        entry
            .markets
            .iter()
            .filter(|m| m.active == Some(true))
            .count(),
    ))
}

/// Look up again by canonical identity so a user-created config cannot enable a retired symbol.
pub fn market_is_active(config: &MarketConfig) -> bool {
    get_market_json(&config.exchange_name, &config.unified_symbol)
        .is_ok_and(|m| m.active == Some(true))
}

pub fn list_symbols(exchange_name: &str) -> anyhow::Result<Vec<String>> {
    let exchange_config = get_exchange_config(exchange_name)?;

    let mut symbols: Vec<String> = vec![];

    for market in &exchange_config.markets {
        symbols.push(market.symbol.clone());
    }

    Ok(symbols)
}

#[test]
fn test_read_json() -> anyhow::Result<()> {
    let list = list_exchange()?;
    println!("{:?}", list);

    let symbols = list_symbols("Bybit")?;
    println!("{:?}", symbols);

    Ok(())
}

#[test]
fn test_get_market_config_by_native_symbol() -> anyhow::Result<()> {
    let market = get_market_config_by_native_symbol("Bybit", "spot", "  BTCUSDT")?;
    println!("{:?}", market);

    Ok(())
}

#[test]
fn test_get_market_config() -> anyhow::Result<()> {
    let market = get_market_config("Bybit", "BTC/USDT")?;
    println!("{:?}", market);

    Ok(())
}
impl MarketConfig {
    /// Routing and REST payloads retain the native ID. Public orders use CCXT symbols.
    pub fn normalize_order_symbol(&self, order: &mut super::Order) {
        if order.symbol == self.trade_symbol
            && (order.category.is_empty() || order.category == self.trade_category)
        {
            order.symbol.clone_from(&self.unified_symbol);
        }
    }
}

#[test]
fn capabilities_ccxt_round_trip() -> anyhow::Result<()> {
    for (exchange, category, native, symbol) in [
        ("bitbank", "spot", "btc_jpy", "BTC/JPY"),
        ("binance", "spot", "BTCUSDT", "BTC/USDT"),
        ("bybit", "spot", "BTCUSDT", "BTC/USDT"),
        ("bybit", "linear", "BTCUSDT", "BTC/USDT:USDT"),
    ] {
        let config = get_market_config_by_native_symbol(exchange, category, native)?;
        assert_eq!(config.unified_symbol, symbol);
        assert_eq!(config, get_market_config(exchange, symbol)?);
        assert!(matches_ccxt_market(&config));
    }
    Ok(())
}
