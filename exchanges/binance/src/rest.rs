use rbot_lib::net::RestDispatch;
// Copyright(c) 2022-2024. yasstake. All rights reserved.

use crate::{
    binance_order_status_vec_to_orders, BinanceAccountInformation, BinanceCancelOrderResponse,
    BinanceOrderResponse, BinanceOrderStatus, BinanceRestBoard,
    BinanceTradeMessage,
};

use anyhow::anyhow;
use polars::{datatypes::DataType, frame::DataFrame, prelude::NamedFrom as _, series::Series};
use rbot_lib::{
    common::{
        flush_log, hmac_sign, split_yyyymmdd, AccountCoins, BoardTransfer, LogStatus,
        MarketConfig, MicroSec, Order, OrderSide, OrderType, ExchangeConfig, Trade, NOW,
    }, db::KEY, net::{rest_delete, rest_get, rest_post, RestApi, RestPage}
};
use rust_decimal::Decimal;
use serde_json::Value;

use anyhow::Context;

#[derive(Clone, Debug)]
pub struct BinanceRestApi {
    server_config: ExchangeConfig,
}

impl BinanceRestApi {
    pub fn new(server_config: &ExchangeConfig) -> Self {
        Self {
            server_config: server_config.clone(),
        }
    }

    pub(crate) async fn board(&self, config: &MarketConfig, limit: usize) -> anyhow::Result<BoardTransfer> {
        let path = "/api/v3/depth";
        let params = format!("symbol={}&limit={limit}", config.trade_symbol);

        let message = self
            .get(path, &params)
            .await
            .with_context(|| "get_board_snapshot error".to_string())?;

        let board: BinanceRestBoard = serde_json::from_value(message)?;
        let mut board: BoardTransfer = board.into();
        board.bids_complete = board.bids.len() < limit;
        board.asks_complete = board.asks.len() < limit;
        Ok(board)
    }
}

impl RestApi for BinanceRestApi {
    fn capabilities(&self, config: Option<&MarketConfig>) -> rbot_lib::net::Capabilities {
        use rbot_lib::net::{Capabilities, Capability::*};
        let exchange = self.server_config.get_exchange_name();
        let Some(caps) = Capabilities::trading(&exchange, config, &["spot"]) else {
            return Capabilities::new(&exchange, config);
        };
        caps.enable(&[TradesRange, ClientOrderId])
            .reject(Klines, "use historical trades instead of candles")
    }

    /// https://binance-docs.github.io/apidocs/spot/en/#order-book
    /// 
    fn get_exchange(&self) -> ExchangeConfig {
        self.server_config.clone()
    }

    async fn send_get_board_snapshot(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<BoardTransfer> {
        self.board(config, crate::BINANCE_BOARD_DEPTH as usize).await
    }

    /// https://binance-docs.github.io/apidocs/spot/en/#recent-trades-list
    async fn send_get_recent_trades(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<Vec<Trade>> {
        log::debug!("get_recent_trades: {:?}", config.trade_symbol);

        let path = "/api/v3/trades";
        let params = format!("symbol={}&limit=1000", config.trade_symbol);

        let messasge = self
            .get(path, &params)
            .await
            .with_context(|| "get_recent_trades error".to_string())?;

        log::debug!("get_recent_trades: {:?}", messasge);

        let trades: Vec<BinanceTradeMessage> = serde_json::from_value(messasge)?;

        log::debug!("get_recent_trades: {:?}", trades.len());

        let mut result: Vec<Trade> = vec![];

        for t in trades {
            result.push(t.to_trade());

            log::debug!("trade: {:?}", t.to_trade());
        }

        Ok(result)
    }

    async fn send_get_trades(
        &self, _: RestDispatch, config: &MarketConfig, start_time: MicroSec,
        end_time: MicroSec, page: &RestPage,
    ) -> anyhow::Result<(Vec<Trade>, RestPage)> {
        anyhow::ensure!(start_time >= 0 && (end_time == 0 || start_time <= end_time), "invalid trade range");
        if end_time != 0 && start_time == end_time {
            return Ok((vec![], RestPage::Done));
        }
        let (trades, cursor) = match page {
            RestPage::New => (self.get_recent_trades(config).await?, None),
            RestPage::Int(0) => return Ok((vec![], RestPage::Done)),
            RestPage::Int(id) if *id > 0 => {
                let from = (*id - 1000).max(0);
                let params = format!("symbol={}&limit=1000&fromId={from}", config.trade_symbol);
                let response = self.get("/api/v3/historicalTrades", &params).await?;
                let rows: Vec<BinanceTradeMessage> = serde_json::from_value(response)?;
                (rows.iter().map(BinanceTradeMessage::to_trade).collect(), Some(*id))
            }
            _ => anyhow::bail!("invalid historicalTrades cursor"),
        };
        history_page(trades, cursor, start_time, end_time)
    }

    fn klines_width(&self) -> i64 {
        0 // No Kline-based gap filling for Binance.
    }

    async fn send_new_order(
        &self, _: RestDispatch,
        config: &MarketConfig,
        side: OrderSide,
        price: Decimal, // when order_type is Market, this value is ignored.
        size: Decimal,
        order_type: OrderType,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        //let server = &self.server_config;

        let path = "/api/v3/order";
        let side = Self::order_side_string(side);

        let order_type_str: &str = match order_type {
            OrderType::Limit => "LIMIT",
            OrderType::Market => "MARKET",
            OrderType::Unknown => return Err(anyhow!("unknown order type")),
        };

        let mut body = format!(
            "symbol={}&side={}&type={}&quantity={}",
            config.trade_symbol, side, order_type_str, size
        );

        if order_type == OrderType::Limit {
            body = format!("{}&price={}&timeInForce=GTC", body, price);
        }

        if let Some(client_order_id) = client_order_id {
            body = format!("{}&newClientOrderId={}", body, client_order_id);
        }

        let message = self
            .post_sign(path, body.as_str())
            .await
            .with_context(|| "new_order error".to_string())?;

        let order: BinanceOrderResponse = serde_json::from_value(message)?;

        let orders: Vec<Order> = order.to_order_vec(config);

        Ok(orders)
    }

    /// https://binance-docs.github.io/apidocs/spot/en/#cancel-all-open-orders-on-a-symbol-trade
    async fn send_cancel_order(&self, _: RestDispatch, config: &MarketConfig, order_id: &str) -> anyhow::Result<Order> {
        let path = "/api/v3/order";
        let body = format!("symbol={}&orderId={}", config.trade_symbol, order_id);

        let message = self
            .delete_sign(path, body.as_str())
            .await
            .with_context(|| "cancel_order error".to_string())?;

        let response: BinanceCancelOrderResponse = serde_json::from_value(message)?;

        Ok(response.to_order(config))
    }

    /// https://binance-docs.github.io/apidocs/spot/en/#current-open-orders-user_data
    async fn send_lookup_order(&self, _: RestDispatch, config: &MarketConfig, id: &str, by_client: bool) -> anyhow::Result<Option<Order>> {
        let key = if by_client { "origClientOrderId" } else { "orderId" };
        let query = format!("symbol={}&{}={}", config.trade_symbol, key, id);
        let response = self.get_sign("/api/v3/order", Some(&query)).await?;
        let order: BinanceOrderStatus = serde_json::from_value(response)?;
        Ok(Some(order.to_order(config)))
    }

    async fn send_open_orders(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
        let path = "/api/v3/openOrders";
        let query = format!("symbol={}", config.trade_symbol);

        let message = self
            .get_sign(path, Some(&query))
            .await
            .with_context(|| "open_orders error".to_string())?;

        let orders: Vec<BinanceOrderStatus> = serde_json::from_value(message)?;

        let orders = binance_order_status_vec_to_orders(config, &orders);

        Ok(orders)
    }

    async fn send_get_account(&self, _: RestDispatch) -> anyhow::Result<AccountCoins> {
        let path = "/api/v3/account";

        let message = self
            .get_sign(path, None)
            .await
            .with_context(|| "get_account error".to_string())?;

        let account: BinanceAccountInformation = serde_json::from_value(message)?;

        Ok(account.into_coins())
    }

    fn history_web_url(&self, config: &MarketConfig, date: MicroSec) -> String {
        // https://data.binance.vision/data/spot/daily/trades/BTCBUSD/BTCBUSD-trades-2022-11-19.zip
        let category = config.trade_category.to_lowercase();

        let (yyyy, mm, dd) = split_yyyymmdd(date);

        // TODO: implement other than spot
        if category == "spot" {
            format!(
                "{}/data/spot/daily/trades/{}/{}-trades-{:04}-{:02}-{:02}.zip",
                self.server_config.get_historical_web_base(),
                config.trade_symbol,
                config.trade_symbol,
                yyyy,
                mm,
                dd
            )
        } else if category == "linear" {
            // https://data.binance.vision/data/futures/um/daily/trades/BTCUSDT/BTCUSDT-trades-2024-08-23.zip

            format!(
                "{}/data/futures/um/daily/trades/{}/{}-trades-{:04}-{:02}-{:02}.zip",
                self.server_config.get_historical_web_base(),
                config.trade_symbol,
                config.trade_symbol,
                yyyy,
                mm,
                dd
            )
        }
        else {
            log::error!("Unknown category category{}, config={:?}, web_base={}", category, config, self.server_config.get_historical_web_base());
            "".to_string()
        }
    }

    
    /// log_df format as below;
    ///     ID(0)      price(1)   size(2)                  timestamp[ms](4)  is_buyer(5)
    /// ┌────────────┬──────────┬──────────┬─────────────┬───────────────┬──────────┬──────────┐
    /// │ column_1   ┆ column_2 ┆ column_3 ┆ column_4    ┆ column_5      ┆ column_6 ┆ column_7 │
    /// │ ---        ┆ ---      ┆ ---      ┆ ---         ┆ ---           ┆ ---      ┆ ---      │
    /// │ i64        ┆ f64      ┆ f64      ┆ f64         ┆ i64           ┆ bool     ┆ bool     │
    /// ╞════════════╪══════════╪══════════╪═════════════╪═══════════════╪══════════╪══════════╡
    /// │ 3730692451 ┆ 56022.0  ┆ 0.005    ┆ 280.11      ┆ 1722988800052 ┆ true     ┆ true     │
    fn logdf_to_archivedf(&self, df: &DataFrame) -> anyhow::Result<DataFrame> {
        anyhow::ensure!(df.width() >= 6, "incomplete Binance archive columns");
        let times = df.select_at_idx(4).context("missing trade timestamp")?.i64()?;
        let timestamp = Series::new(KEY::timestamp.into(),
            times.iter().map(|t| t.map(archive_micros)).collect::<Vec<_>>());

        let id_org = df.select_at_idx(0).unwrap();
        let id_org = id_org.cast(&DataType::String)?;        
        let mut id = id_org.as_series().context("missing trade IDs")?.clone();
        id.rename(KEY::id.into());
        
        let side = df.select_at_idx(5).unwrap().clone();

        anyhow::ensure!(side.null_count() == 0, "missing Binance maker flag");
        let side_vec: Vec<String> = side.bool()?.iter()
            .map(|maker| crate::message::taker_side(maker).to_string()).collect();
        let side = Series::new(KEY::order_side.into(), side_vec);

        let mut price = df.select_at_idx(1).unwrap().cast(&DataType::Float64)?;
        price.rename(KEY::price.into());

        let mut size = df.select_at_idx(2).unwrap().cast(&DataType::Float64)?;
        size.rename(KEY::size.into());

        let df = DataFrame::new_infer_height(vec![timestamp.into(), side.into(), price, size, id.into()])?;

        Ok(df)

    }
}

impl BinanceRestApi {
    async fn get(&self, path: &str, params: &str) -> anyhow::Result<Value> {
        let server = &self.server_config;
        let query = format!("{}?{}", path, params);

        log::debug!("path{} / body: {}", path, query);
        flush_log();

        let response = rest_get(&server.get_public_api(), &query, vec![], None, None)
            .await
            .with_context(|| format!("rest_get error: {}/{}", server.get_public_api(), query))?;

        log::debug!("path{} / body: {}", path, response);

        Self::parse_binance_result(response)
    }

    async fn get_sign(&self, path: &str, params: Option<&str>) -> anyhow::Result<Value> {
        let server = &self.server_config;
        let api_key = server.get_api_key().extract();
        let api_secret = server.get_api_secret().extract();

        let headers: Vec<(&str, &str)> = vec![("X-MBX-APIKEY", &api_key)];

        let q = params.map(|p| p.to_string()).unwrap_or_default();

        let query = Self::sign_with_timestamp(&api_secret, &q);
        let message = rest_get(&server.get_public_api(), path, headers, Some(&query), None)
            .await
            .with_context(|| {
                format!(
                    "binance_get_sign error {}/{}",
                    server.get_public_api(),
                    path
                )
            })?;

        log::debug!("AUTH GET: path{} / body: {} / {:?}", path, q, message);

        Self::parse_binance_result(message)
    }

    async fn post_sign(&self, path: &str, body: &str) -> anyhow::Result<Value> {
        let server = &self.server_config;
        let api_key = server.get_api_key().extract();
        let api_secret = server.get_api_secret().extract();

        let headers: Vec<(&str, &str)> = vec![
            ("X-MBX-APIKEY", &api_key),
            ("Content-Type", "application/x-www-form-urlencoded"),
        ];

        let body = Self::sign_with_timestamp(&api_secret, body);

        log::debug!("path{} / body: {}", path, body);
        let message = rest_post(&server.get_public_api(), path, headers, &body)
            .await
            .with_context(|| format!("post_sign error {}/{}", server.get_public_api(), path))?;

        Self::parse_binance_result(message)
    }

    fn sign_with_timestamp(secret_key: &str, message: &str) -> String {
        let time = (NOW() / 1_000) as u64;

        let message = format!("{}&recvWindow={}&timestamp={}", message, 6000, time);

        let sign = hmac_sign(secret_key, &message);

        format!("{}&signature={}", message, sign)
    }

    pub async fn delete_sign(&self, path: &str, body: &str) -> anyhow::Result<Value> {
        let server = &self.server_config;

        let api_key = server.get_api_key().extract();
        let api_secret = server.get_api_secret().extract();

        let headers: Vec<(&str, &str)> = vec![("X-MBX-APIKEY", &api_key)];

        let body = Self::sign_with_timestamp(&api_secret, body);

        log::debug!("path{} / body: {}", path, body);
        let result = rest_delete(&server.get_public_api(), path, headers, &body)
            .await
            .with_context(|| format!("delete_sign error {}/{}", server.get_public_api(), path))?;

        Self::parse_binance_result(result)
    }

    fn order_side_string(side: OrderSide) -> String {
        if side == OrderSide::Buy {
            "BUY".to_string()
        } else if side == OrderSide::Sell {
            "SELL".to_string()
        } else {
            panic!("Unknown order side");
        }
    }

    pub fn parse_binance_result(message: String) -> anyhow::Result<Value> {
        let v = serde_json::from_str::<Value>(&message)
            .with_context(|| format!("json format error {:?}", message))?;

        // An error reply with a non-integer code or without "msg" used to panic here.
        if let Some(code) = v.get("code") {
            let msg = v.get("msg").and_then(Value::as_str).unwrap_or_default();

            let err_message = format!("{}: {}\n{}", code, msg, message);
            return Err(anyhow!(err_message));
        }

        Ok(v)
    }

    pub async fn get_historical_trades(
        &self,
        config: &MarketConfig,
        from_id: i64,
        from_time: MicroSec,
    ) -> anyhow::Result<Vec<Trade>> {
        let path = "/api/v3/historicalTrades";

        let params = if from_id == 0 {
            format!("symbol={}&limit=1000", config.trade_symbol)
        } else {
            format!(
                "symbol={}&fromId={}&limit=1000",
                config.trade_symbol, from_id
            )
        };

        let result = self.get(path, &params).await?;

        let binance_trades: Vec<BinanceTradeMessage> = serde_json::from_value(result)?;

        let mut trades: Vec<Trade> = vec![];

        for t in binance_trades {
            let mut trade = t.to_trade();

            if from_time != 0 && trade.time < from_time {
                continue;
            }

            trade.status = LogStatus::FixArchiveBlock;

            trades.push(trade);
        }

        Ok(trades)
    }
}

#[cfg(test)]
mod binance_api_test {
    use super::*;
    use crate::{BinanceConfig, BinanceServerConfig};
    use rbot_lib::common::{init_debug_log, init_log, DAYS};
    use rust_decimal_macros::dec;

    #[test]
    fn parse_binance_result_reports_errors_without_panicking() {
        let ok = BinanceRestApi::parse_binance_result(r#"{"symbol":"BTCUSDT"}"#.into()).unwrap();
        assert_eq!(ok["symbol"], "BTCUSDT");

        let err = BinanceRestApi::parse_binance_result(r#"{"code":-1121,"msg":"Invalid symbol."}"#.into())
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("-1121: Invalid symbol."), "{err}");

        // Missing "msg" or a non-integer code is still an error, not a panic.
        assert!(BinanceRestApi::parse_binance_result(r#"{"code":-1000}"#.into()).is_err());
        assert!(BinanceRestApi::parse_binance_result(r#"{"code":"X","msg":1}"#.into()).is_err());
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_board_snapshot() -> anyhow::Result<()> {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        let result = api.get_board_snapshot(&config).await?;
        println!("result: {:?}", result);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_recent_trades() -> anyhow::Result<()> {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        let result = api.get_recent_trades(&config).await?;
        println!("result: {:?}", result);

        Ok(())
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_trades() -> anyhow::Result<()> {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        let (trades, page) = api.get_trades(&config, 0, 0, &RestPage::New).await?;
        println!("first: {:?}", trades[0]);
        println!("end t: {:?}", trades[trades.len() - 1]);

        let (trades, _page) = api.get_trades(&config, 0, 0, &page).await?;
        println!("first: {:?}", trades[0]);
        println!("end t: {:?}", trades[trades.len() - 1]);

        Ok(())
    }

    #[tokio::test]
    async fn test_klines() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        assert_eq!(api.klines_width(), 0);
        assert!(api.get_klines(&config, 0, 0, &RestPage::New).await.is_err());
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_new_order_limit() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        let result = api
            .new_order(
                &config,
                OrderSide::Buy,
                dec![50000],
                dec![0.001],
                OrderType::Limit,
                None,
            )
            .await;
        println!("result: {:?}", result);
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_new_order_market() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        init_debug_log();

        let result = api
            .new_order(
                &config,
                OrderSide::Buy,
                dec![0],
                dec![0.001],
                OrderType::Market,
                None,
            )
            .await;
        println!("result: {:?}", result);
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_open_orders() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        init_debug_log();

        let result = api.open_orders(&config).await;
        println!("result: {:?}", result);
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_get_account() -> anyhow::Result<()> {
        let server = BinanceServerConfig::new(false);
        let api = BinanceRestApi::new(&server);

        init_debug_log();
        let result = api.get_account().await?;
        println!("result: {:?}", result);

        Ok(())
    }
    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_get_historical_trades() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        let result = api.get_historical_trades(&config, 0, 0).await;
        println!("result: {:?}", result);
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_get_historical_trades_from_id_10000() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        init_debug_log();

        let result = api.get_historical_trades(&config, 10000, 0).await;
        println!("result: {:?}", result);
    }

    #[test]
    fn test_historical_trade_url() {
        let server = BinanceServerConfig::new(false);
        let config = BinanceConfig::BTCUSDT();
        let api = BinanceRestApi::new(&server);

        init_log();

        let url = api.history_web_url(&config, NOW() - DAYS(2));
        println!("url={}", url);


        assert!(!url.is_empty());
    }
}

// The cursor is exclusive. A page newer than the requested range can be
// empty after filtering, but must still advance to the preceding IDs.
fn history_page(mut trades: Vec<Trade>, cursor: Option<i64>, start: i64, end: i64)
    -> anyhow::Result<(Vec<Trade>, RestPage)> {
    let mut previous = None;
    for t in &trades {
        let id = t.id.parse::<i64>()?;
        anyhow::ensure!(id >= 0 && previous.is_none_or(|(last,time)| id > last && t.time >= time),
            "non-monotonic Binance trade page");
        previous = Some((id,t.time));
    }
    let Some(first) = trades.first() else { return Ok((vec![], RestPage::Done)) };
    let oldest = first.id.parse::<i64>()?;
    anyhow::ensure!(cursor.is_none_or(|id| oldest < id), "historicalTrades cursor did not advance");
    let next = if oldest == 0 || first.time < start { RestPage::Done } else { RestPage::Int(oldest) };
    trades.retain(|t| cursor.is_none_or(|id| t.id.parse::<i64>().is_ok_and(|n| n < id))
        && t.time >= start && (end == 0 || t.time < end));
    Ok((trades, next))
}

// Binance spot archives switched from milliseconds to microseconds in 2025.
fn archive_micros(timestamp: i64) -> i64 {
    if (0..1_000_000_000_000_000).contains(&timestamp) {
        timestamp * 1_000
    } else {
        timestamp
    }
}

#[test]
fn capabilities_binance_archive_time() {
    assert_eq!(archive_micros(1_735_689_599_999), 1_735_689_599_999_000);
    assert_eq!(archive_micros(1_735_689_600_000_123), 1_735_689_600_000_123);
}

#[test]
fn capabilities_history_page_boundaries() -> anyhow::Result<()> {
    let trade = |id: i64, time| Trade::new(time, OrderSide::Buy, Decimal::ONE,
        Decimal::ONE, LogStatus::UnFix, &id.to_string());
    let (rows, page) = history_page(vec![trade(7, 30), trade(8, 31)], None, 20, 30)?;
    assert!(rows.is_empty());
    assert_eq!(page, RestPage::Int(7));
    let (rows, page) = history_page(vec![trade(5, 20), trade(6, 29), trade(7, 30)], Some(7), 20, 30)?;
    assert_eq!(rows.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(), ["5","6"]);
    assert_eq!(page, RestPage::Int(5));
    let (rows, page) = history_page(vec![trade(3, 19), trade(4, 20), trade(5, 20)], Some(5), 20, 30)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "4");
    assert_eq!(page, RestPage::Done);
    assert!(history_page(vec![trade(7, 20)], Some(7), 20, 30).is_err());
    assert_eq!(history_page(vec![], None, 0, 0)?.1, RestPage::Done);
    Ok(())
}

#[test]
fn capabilities_archive_rows_keep_ids_and_taker_side() -> anyhow::Result<()> {
    let api = BinanceRestApi::new(&ExchangeConfig::open("binance",false)?);
    let raw = polars::df![
        "id" => [101_i64,102],
        "price" => [20_i64,21],
        "qty" => [1_i64,2],
        "quote" => [20_i64,42],
        "time" => [1_735_689_600_000_000_i64,1_735_689_600_000_001],
        "buyer_maker" => [true,false]
    ]?;
    let df = api.logdf_to_archivedf(&raw)?;
    assert_eq!(df.column(KEY::id)?.str()?.get(0),Some("101"));
    assert_eq!(df.column(KEY::timestamp)?.i64()?.get(1),Some(1_735_689_600_000_001));
    assert_eq!(df.column(KEY::order_side)?.str()?.get(0),Some("Sell"));
    assert_eq!(df.column(KEY::order_side)?.str()?.get(1),Some("Buy"));
    assert_eq!(df.column(KEY::size)?.f64()?.get(1),Some(2.0));
    Ok(())
}
