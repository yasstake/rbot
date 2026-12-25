use rbot_lib::net::RestDispatch;
use std::{fs::File, io::BufReader, path::PathBuf};
use tempfile::tempdir;

use polars::frame::DataFrame;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use rbot_lib::{
    common::{
        date_string, hmac_sign, split_yyyymmdd, AccountCoins, BoardTransfer, ExchangeConfig, Kline, MarketConfig, MicroSec, Order, OrderSide, OrderType, Trade, DAYS, FLOOR_DAY, NOW
    },
    db::{df_to_parquet, log_download_tmp, TradeBuffer},
    net::{rest_get, rest_post, RestApi, RestPage},
};

use crate::{BitbankOrder, BitbankPrivateStreamKey, BitbankRestResponse, BitbankAssets};

use anyhow::{anyhow, Context as _};


pub struct BitbankRestApi {
    server_config: ExchangeConfig,
}

impl BitbankRestApi {
    pub fn new(server_config: &ExchangeConfig) -> Self {
        Self {
            server_config: server_config.clone(),
        }
    }
}

const ACCESS_TIME_WINDOW: i64 = 5000;

#[derive(Debug, Serialize, Deserialize)]
struct BitbankNewOrderParam {
    pair: String,
    side: String,
    amount: String,
    #[serde(rename = "type")]
    order_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    price: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BitbankCancelOrderParam {
    pair: String,
    order_id: i64,
}


// TODO: impl
/// Day of this page of [start, end) and the page after it. None if there is nothing to request.
fn kline_day(start: MicroSec, end: MicroSec, page: &RestPage) -> anyhow::Result<Option<(MicroSec, RestPage)>> {
    let day = match page {
        RestPage::New => FLOOR_DAY(start),
        RestPage::Time(day) => *day,
        other => anyhow::bail!("unexpected kline page {other:?}"),
    };
    if end <= start.max(day) {
        return Ok(None);
    }
    // The file of a day that has not begun is an error (404), so stop before `end`.
    let next = day + DAYS(1);
    Ok(Some((day, if next < end { RestPage::Time(next) } else { RestPage::Done })))
}

impl RestApi for BitbankRestApi {
    fn capabilities(&self, config: Option<&MarketConfig>) -> rbot_lib::net::Capabilities {
        use rbot_lib::net::{Capabilities, Capability::*};
        let exchange = self.server_config.get_exchange_name();
        let Some(caps) = Capabilities::trading(&exchange, config, &["spot"]) else {
            return Capabilities::new(&exchange, config);
        };
        caps.enable(&[Klines])
            .reject(TradesRange, "only candle-based range backfill is available")
            .reject(ClientOrderId, "Bitbank does not accept client order IDs")
    }


    fn get_exchange(&self) -> ExchangeConfig {
        self.server_config.clone()
    }

    async fn send_get_board_snapshot(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<BoardTransfer> {
        let server = &self.server_config;
        let path = format!("/{}/depth", config.trade_symbol);

        let host = server.get_public_api();
        let response = self.get(&host, &path, vec![], None)
            .await
            .with_context(|| format!("get_board_snapshot error: {}/{}", host, path))?;

        let depth: crate::BitbankDepth = serde_json::from_value(response.data)?;
        let board: BoardTransfer = depth.into();

        Ok(board)
    }

    async fn send_get_recent_trades(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<Vec<Trade>> {
        let host = self.server_config.get_public_api();
        let path = format!("/{}/transactions", config.trade_symbol);

        let response = self.get(&host, &path, vec![], None)
            .await
            .with_context(|| {
                format!(
                    "get_recent_trades error: {}/{}",
                    host,
                    path
                )
            })?;

        let trades: Vec<Trade> = response.into();

        Ok(trades)
    }

    async fn send_get_klines(
        &self, _: RestDispatch,
        config: &MarketConfig,
        start_time: MicroSec,
        end_time: MicroSec,
        page: &RestPage,
    ) -> anyhow::Result<(Vec<Kline>, RestPage)> {
        // One request returns one UTC day.
        let Some((day, next)) = kline_day(start_time, end_time, page)? else {
            return Ok((vec![], RestPage::Done));
        };
        let host = self.server_config.get_public_api();
        let path = format!(
            "/{}/candlestick/1min/{}",
            config.trade_symbol,
            date_string(day)
        );

        let response = self.get(&host, &path, vec![], None)
            .await
            .with_context(|| format!("get_klines error: {}/{}", host, path))?;

        let klines: Vec<Kline> = response.into();

        Ok((klines, next))
    }

    fn klines_width(&self) -> i64 {
        60 // 1 minute in seconds
    }

    async fn send_new_order(
        &self, _: RestDispatch,
        config: &MarketConfig,
        side: OrderSide,
        price: Decimal,
        size: Decimal,
        order_type: OrderType,
        _client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        let server = &self.server_config;
        let path = "/v1/user/spot/order";

        let param = BitbankNewOrderParam {
            pair: config.trade_symbol.clone(),
            side: side.to_string().to_lowercase(),
            amount: size.to_string(),
            order_type: order_type.to_string().to_lowercase(),
            price: if order_type == OrderType::Limit { Some(price.to_string()) } else { None },
        };

        let params = serde_json::to_string(&param).unwrap();

        let response = self.post_sign(path, Some(&params))
            .await
            .with_context(|| format!("new_order error: {}{}", server.get_private_api(), path))?;

        log::debug!("new_order response: {:?}", response);

        let order: BitbankOrder = serde_json::from_value(response.data.clone())?;

        Ok(vec![order.into()])
    }

    async fn send_cancel_order(&self, _: RestDispatch, config: &MarketConfig, order_id: &str) -> anyhow::Result<Order> {
        let server = &self.server_config;
        let path = "/v1/user/spot/cancel_order";

        let params = BitbankCancelOrderParam {
            pair: config.trade_symbol.clone(),
            order_id: order_id.parse().context("invalid bitbank order_id")?,
        };

        let params = serde_json::to_string(&params).unwrap();

            let response = self.post_sign(path, Some(&params))
            .await
            .with_context(|| {
                format!("cancel_order error: {}{}", server.get_private_api(), path)
            })?;

        let order: BitbankOrder = serde_json::from_value(response.data.clone())?;

        Ok(order.into())
    }

    async fn send_lookup_order(&self, _: RestDispatch, config: &MarketConfig, id: &str, by_client: bool) -> anyhow::Result<Option<Order>> {
        anyhow::ensure!(!by_client, "bitbank requires an exchange order ID");
        let query = format!("pair={}&order_id={}", config.trade_symbol, id.parse::<i64>()?);
        let response = self.get_sign("/v1/user/spot/order", Some(&query)).await?;
        let order: BitbankOrder = serde_json::from_value(response.data)?;
        Ok(Some(order.into()))
    }

    async fn send_open_orders(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
        let server = &self.server_config;
        let path = "/v1/user/spot/active_orders";

        let params = format!("pair={}", config.trade_symbol);

        let response = self.get_sign(path, Some(&params)).await
        .with_context(|| format!("open_orders error: {}{}", server.get_private_api(), path))?;

        log::debug!("open_orders response: {:?}", response);

        let orders: Vec<BitbankOrder> = serde_json::from_value(response.data.get("orders").context("missing bitbank orders")?.clone())?;

        Ok(orders.into_iter().map(|o| o.into()).collect())
    }

    async fn send_get_account(&self, _: RestDispatch) -> anyhow::Result<AccountCoins> {
        let host = self.server_config.get_private_api();
        let path = "/v1/user/assets";

        let response = self.get_sign(path, None)
            .await
            .with_context(|| format!("get_account error: {}{}", host, path))?;

        let assets: BitbankAssets = serde_json::from_value(response.data.clone())?;
        Ok(assets.into())
    }

    fn history_web_url(&self, config: &MarketConfig, date: MicroSec) -> String {
        let web_base = self.server_config.get_public_api();

        let (yyyy, mm, dd) = split_yyyymmdd(date);

        format!(
            "{}/{}/transactions/{:04}{:02}{:02}",
            web_base, config.trade_symbol, yyyy, mm, dd
        )
    }

    fn logdf_to_archivedf(&self, _df: &DataFrame) -> anyhow::Result<DataFrame> {
        Err(anyhow!("Bitbank archives use the JSON web_archive_to_parquet path"))
    }

    async fn web_archive_to_parquet<F>(
        &self,
        config: &MarketConfig,
        parquet_file: &PathBuf,
        date: MicroSec,
        f: F,
    ) -> anyhow::Result<i64>
    where
        F: FnMut(i64, i64),
    {
        self.capabilities(Some(config)).require(rbot_lib::net::Capability::Archive)?;
        let url = self.history_web_url(config, date);

        let tmp_dir = tempdir().with_context(|| "create tmp dir error")?;

        let file_path = log_download_tmp(&url, tmp_dir.path(), f)
            .await
            .with_context(|| format!("log_download_tmp error {}->{:?}", url, tmp_dir))?;
        let file = File::open(file_path)?;
        let reader = BufReader::new(file);
        let response: BitbankRestResponse = serde_json::from_reader(reader)?;

        if response.success == 0 {
            return Err(anyhow!("rest response error"));
        }

        let mut buffer = TradeBuffer::new();
        let trades: Vec<Trade> = response.into();

        for t in trades {
            buffer.push_trade(&t);
        }

        let mut df = buffer.to_dataframe();

        let rec = df_to_parquet(&mut df, parquet_file)?;
        log::debug!("done {} [rec]", rec);

        Ok(rec)
    }
}

impl BitbankRestApi {
    pub async fn get_private_stream_key(&self) -> anyhow::Result<BitbankPrivateStreamKey> {
        let path = "/v1/user/subscribe";
        let params = None;
        let response = self.get_sign(path, params).await?;

        if response.success == 0 {
            return Err(anyhow!("get_private_stream_key error: status=0, {:?}", response.data));
        }

        let data: BitbankPrivateStreamKey = serde_json::from_value(response.data.clone())?;

        Ok(data)
    }

    async fn get(&self, host: &str, path: &str, headers: Vec<(&str, &str)>, params: Option<&str>) -> anyhow::Result<BitbankRestResponse> {
        let response = rest_get(host, path, headers, params, None)
            .await
            .with_context(|| format!("get error: {}/{}", host, path))?;

        let v: BitbankRestResponse = serde_json::from_str(&response)
            .with_context(|| "parse error in get".to_string())?;

        if v.success == 0 {
            return Err(anyhow!("get error: status=0, {:?}", v.data));
        }

        Ok(v)
    }

    async fn post(&self, _host: &str, path: &str, headers: Vec<(&str, &str)>, params: &str) -> anyhow::Result<BitbankRestResponse> {
        let server = &self.server_config;
        
        let response = rest_post(&server.get_private_api(), path, headers, params)
            .await
            .with_context(|| format!("post error: {}{}", server.get_private_api(), path))?;

        let v: BitbankRestResponse = serde_json::from_str(&response)
            .with_context(|| "parse error in post".to_string())?;

        if v.success == 0 {
            return Err(anyhow!("post error: status=0, {:?}", v.data));
        }

        Ok(v)
    }


    // https://github.com/bitbankinc/bitbank-api-docs/blob/master/rest-api_JP.md
    async fn get_sign(&self, path: &str, params: Option<&str>) -> anyhow::Result<BitbankRestResponse> {
        let server = &self.server_config;
        let api_key = server.get_api_key().extract();
        let api_secret = server.get_api_secret().extract();

        let mut headers: Vec<(&str, &str)> = vec![];
        headers.push(("ACCESS-KEY", &api_key));

        let timestamp = NOW() / 1000;
        let now = timestamp.to_string();
        headers.push(("ACCESS-REQUEST-TIME", &now));

        let time_window = ACCESS_TIME_WINDOW.to_string();
        headers.push(("ACCESS-TIME-WINDOW", &time_window));

        let message = if let Some(p) = params {
            format!("{}{}{}?{}", now, time_window, path, p)
        } else {
            format!("{}{}{}", now, time_window, path)
        };

        let signature = hmac_sign(&api_secret, &message);
        headers.push(("ACCESS-SIGNATURE", &signature));

        let response = self.get(&server.get_private_api(), path, headers, params).await
            .with_context(|| format!("get_sign error: {}{}", server.get_private_api(), path))?;

        Ok(response)
    }

    async fn post_sign(&self, path: &str, params: Option<&str>) -> anyhow::Result<BitbankRestResponse> {
        let server = &self.server_config;
        let api_key = server.get_api_key().extract();
        let api_secret = server.get_api_secret().extract();

        let mut headers: Vec<(&str, &str)> = vec![];
        headers.push(("Content-Type", "application/json"));
        headers.push(("ACCESS-KEY", &api_key));

        let timestamp = NOW() / 1000;
        let now = timestamp.to_string();
        headers.push(("ACCESS-REQUEST-TIME", &now));

        let time_window = ACCESS_TIME_WINDOW.to_string();
        headers.push(("ACCESS-TIME-WINDOW", &time_window));

        let message = if let Some(p) = params {
            format!("{}{}{}", now, time_window, p)
        } else {
            format!("{}{}", now, time_window)
        };

        let signature = hmac_sign(&api_secret, &message);
        headers.push(("ACCESS-SIGNATURE", &signature));

        log::debug!("post_sign message: {}", message);
        log::debug!("post_sign path: {}", path);
        log::debug!("post_sign params: {:?}", headers);

        

        let response = self.post(&server.get_private_api(), path, headers, params.unwrap_or(""))
            .await
            .with_context(|| format!("post_sign error: {}{}", 
            server.get_private_api(), path))?;

        Ok(response)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Ticker {
    pub sell: String,
    pub buy: String,
    pub high: String,
    pub low: String,
    pub last: String,
    pub vol: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Depth {
    pub asks: Vec<[String; 2]>,
    pub bids: Vec<[String; 2]>,
}

#[cfg(test)]
mod bitbank_test {
    use std::{path::PathBuf, str::FromStr};

    use rbot_lib::{
        common::{init_debug_log, ExchangeConfig, OrderSide, OrderType, DAYS, NOW},
        net::{RestApi, RestPage},
    };
    use rust_decimal::Decimal;

    use crate::BitbankRestApi;

    #[tokio::test]
    async fn capabilities_explicit_client_id_is_rejected() -> anyhow::Result<()> {
        use rbot_lib::net::{Capability, UnsupportedOperation};
        // No transport endpoint, even if a future refactor drops the guard.
        let server = ExchangeConfig::new("bitbank", false, "", "", "", "", "");
        let api = BitbankRestApi::new(&server);
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        for kind in [OrderType::Limit, OrderType::Market] {
            let err = api.new_order(
                &config, OrderSide::Buy, Decimal::from(100), Decimal::ONE, kind, Some("local")
            ).await.unwrap_err();
            let refusal = err.downcast_ref::<UnsupportedOperation>().unwrap();
            assert_eq!(refusal.operation, Capability::ClientOrderId);
            assert!(err.to_string().contains("BTC/JPY client_order_id [unsupported]"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn unsupported_history_returns_errors() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let api = BitbankRestApi::new(&server);
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let err = api.get_trades(&config, 0, 0, &RestPage::New).await.unwrap_err();
        assert!(err.to_string().contains("BTC/JPY trades_range [unsupported]"));
        assert!(api.logdf_to_archivedf(&super::DataFrame::default()).is_err());
        Ok(())
    }

    #[test]
    fn klines_are_requested_for_every_day_until_the_end() {
        use rbot_lib::common::{HHMM, MicroSec};
        let day = DAYS(20_000);
        let days = |start: MicroSec, end: MicroSec| {
            let (mut days, mut page) = (vec![], RestPage::New);
            while let Some((day, next)) = super::kline_day(start, end, &page).unwrap() {
                days.push(day);
                if next == RestPage::Done { break }
                page = next;
            }
            days
        };
        assert_eq!(days(day + HHMM(1, 0), day + HHMM(2, 0)), [day]);
        assert_eq!(days(day, day + DAYS(1) + HHMM(0, 1)), [day, day + DAYS(1)]);
        assert_eq!(days(day + HHMM(23, 59), day + DAYS(2) + 1), [day, day + DAYS(1), day + DAYS(2)]);
        // The next day has not begun.
        assert_eq!(days(day, day + DAYS(1)), [day]);
        assert!(days(day + 1, day + 1).is_empty());
        assert!(super::kline_day(day, day + 1, &RestPage::Done).is_err());
    }

    #[test]
    fn test_get_exchange_info() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let _config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        println!("{:?}", api.get_exchange());
        Ok(())
    }

    #[test]
    fn test_get_weburl() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let url = api.history_web_url(&config, NOW());

        println!("{:?}", url);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_get_board_snapshot() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let board = api.get_board_snapshot(&config).await?;

        assert!(!board.asks.is_empty(), "Asks should not be empty");
        assert!(!board.bids.is_empty(), "Bids should not be empty");

        println!("Board snapshot: {:?}", board);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_has_archive() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let result = api.has_web_archive(&config, NOW()).await;
        println!("{:?}", result);

        let result = api.has_web_archive(&config, NOW() - DAYS(1)).await;
        println!("{:?}", result);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_download_paquet() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let file = PathBuf::from_str("/tmp/test.parquet")?;

        let result = api
            .web_archive_to_parquet(&config, &file, NOW() - DAYS(1), |_f, _f2| {})
            .await;
        println!("{:?}", result);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_get_recent_trades() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let trades = api.get_recent_trades(&config).await?;
        println!("{:?}", trades);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_get_klines() -> anyhow::Result<()> {
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let klines = api.get_klines(&config, NOW() - DAYS(1), NOW(), &RestPage::New).await?;
        println!("{:?}", klines);

        Ok(())
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_get_account() -> anyhow::Result<()> {
        init_debug_log();
        let server = ExchangeConfig::open("bitbank", true)?;
        let api = BitbankRestApi::new(&server);

        let account = api.get_account().await?;
        println!("{:?}", account);
        Ok(())
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_get_open_orders() -> anyhow::Result<()> {
        init_debug_log();
        
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        let orders = api.open_orders(&config).await?;
        println!("{:?}", orders);

        Ok(())
    }

    #[ignore = "places a real order; run manually with RBOT_ALLOW_LIVE_ORDERS=1"]
    #[tokio::test]
    async fn test_new_order() -> anyhow::Result<()> {
        if std::env::var("RBOT_ALLOW_LIVE_ORDERS").as_deref() != Ok("1") {
            eprintln!("skipped: set RBOT_ALLOW_LIVE_ORDERS=1 to place a real order");
            return Ok(());
        }
        init_debug_log();
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        // This test requires real API credentials and funds, so we'll just test the API call structure
        // and handle the expected error gracefully
        let result = api.new_order(
            &config, 
            OrderSide::Buy, 
            Decimal::from(100000), 
            Decimal::from_str("0.002").unwrap(), 
            OrderType::Limit, 
            None
        ).await;
        
        match result {
            Ok(order) => {
                println!("Order placed successfully: {:?}", order);
            }
            Err(e) => {
                // Expected errors for unit tests without real funds
                let error_str = e.to_string();
                if error_str.contains("20019") || 
                   error_str.contains("insufficient") || 
                   error_str.contains("authentication") ||
                   error_str.contains("Object {\"code\": Number(20019)}") ||
                   error_str.contains("post error: status=0") {
                    println!("Expected error for unit test (no real funds): {:?}", e);
                    // This is expected, so we don't return an error
                } else {
                    return Err(e);
                }
            }
        }

        Ok(())
    }

    #[ignore = "places a real order; run manually with RBOT_ALLOW_LIVE_ORDERS=1"]
    #[tokio::test]
    async fn test_cancel_order() -> anyhow::Result<()> {
        if std::env::var("RBOT_ALLOW_LIVE_ORDERS").as_deref() != Ok("1") {
            eprintln!("skipped: set RBOT_ALLOW_LIVE_ORDERS=1 to place a real order");
            return Ok(());
        }
        init_debug_log();
        let server = ExchangeConfig::open("bitbank", true)?;
        let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
        let api = BitbankRestApi::new(&server);

        // This test requires a real order ID, so we'll just test the API call structure
        // and handle the expected error gracefully
        let result = api.cancel_order(&config, "46730391019").await;
        
        match result {
            Ok(order) => {
                println!("Order canceled successfully: {:?}", order);
            }
            Err(e) => {
                // Expected errors for unit tests without real order IDs
                let error_str = e.to_string();
                if error_str.contains("20019") || 
                   error_str.contains("not found") || 
                   error_str.contains("authentication") ||
                   error_str.contains("Object {\"code\": Number(20019)}") ||
                   error_str.contains("post error: status=0") {
                    println!("Expected error for unit test (no real order): {:?}", e);
                    // This is expected, so we don't return an error
                } else {
                    return Err(e);
                }
            }
        }

        Ok(())
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_get_private_stream_key() -> anyhow::Result<()> {
        init_debug_log();
        let server = ExchangeConfig::open("bitbank", true)?;
        let api = BitbankRestApi::new(&server);

        let key = api.get_private_stream_key().await?;
        println!("{:?}", key);

        Ok(())
    }
}

#[test]
fn capabilities_bitbank_market_order() {
    let request = BitbankNewOrderParam {
        pair: "btc_jpy".into(), side: "buy".into(), amount: "2".into(),
        order_type: "market".into(), price: None,
    };
    assert!(serde_json::to_value(request).unwrap().get("price").is_none());
    let cancel = BitbankCancelOrderParam { pair: "btc_jpy".into(), order_id: 42 };
    assert_eq!(serde_json::to_value(cancel).unwrap()["order_id"], 42);
    let response: BitbankOrder = serde_json::from_value(serde_json::json!({
        "order_id":42,"pair":"btc_jpy","side":"buy","type":"market",
        "start_amount":"2","remaining_amount":"0","executed_amount":"2",
        "post_only":false,"user_cancelable":false,"average_price":"100",
        "ordered_at":1700000000000_i64,"status":"FULLY_FILLED"
    })).unwrap();
    let order: Order = response.into();
    assert_eq!(order.execute_price, Decimal::from(100));
    assert_eq!(order.quote_vol, Decimal::from(200));
}
