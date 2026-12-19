// Copyright(c) 2023-4. yasstake. All rights reserved.
// Abloultely no warranty.

use std::path::PathBuf;

use anyhow::anyhow;
use anyhow::Context;
use parquet::column::page::Page;
use polars::lazy::frame::LazyFrame;
use pyo3::Py;
use pyo3::PyAny;
use pyo3::Python;
use reqwest::StatusCode;
use tempfile::tempdir;

// use crossbeam_channel::Receiver;
use crate::common::time_string;
use crate::common::AccountCoins;
use crate::common::ExchangeConfig;
use crate::common::Kline;
use crate::common::{
    BoardTransfer, MarketConfig, MicroSec, Order, OrderSide, OrderType, Trade, DAYS, TODAY,
};
use crate::db::csv_to_df;
use crate::db::df_to_parquet;
use crate::db::log_download_tmp;
use polars::frame::DataFrame;
use reqwest::Method;
use rust_decimal::Decimal;
//use crate::db::KEY::low;
use async_trait::async_trait;

use super::Capability;
use super::create_ccxt_none;
use super::CcxtOrderBook;
use super::CcxtTrade;


#[derive(PartialEq, Debug)]
pub enum RestPage {
    New,
    Done,
    Time(MicroSec),
    Int(i64),
    Key(String)
}



/// Only the checked entry points in this module can construct a dispatch token.
pub struct RestDispatch(());

pub trait RestApi {
    fn capabilities(&self, config: Option<&MarketConfig>) -> super::Capabilities {
        super::Capabilities::new(&self.get_exchange().get_exchange_name(), config)
    }

    fn get_exchange(&self) -> ExchangeConfig;

    fn get_ccxt_handle(&self) -> Py<PyAny>{
        return create_ccxt_none();
    }

    fn get_page_type(&self) -> RestPage {
        RestPage::Int(0)
    }

    async fn get_board_snapshot(&self, config: &MarketConfig) -> anyhow::Result<BoardTransfer> {
        self.capabilities(Some(config)).require(Capability::BoardSnapshot)?;
        self.send_get_board_snapshot(RestDispatch(()), config).await
    }

    async fn send_get_board_snapshot(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<BoardTransfer> {
        let ccxt = self.get_ccxt_handle();

        let board = Python::attach(|py| {
            let params = (config.unified_symbol.clone(), );
            let board = ccxt.call_method1(py, "get_board_snapshot", params)?;

            let board_json = board.extract::<String>(py)?;

            let board_json = serde_json::from_str::<CcxtOrderBook>(&board_json)?;
            

            let board: BoardTransfer = board_json.into();

            Ok(board)
        });

        board
    }

    async fn get_recent_trades(&self, config: &MarketConfig) -> anyhow::Result<Vec<Trade>> {
        self.capabilities(Some(config)).require(Capability::RecentTrades)?;
        self.send_get_recent_trades(RestDispatch(()), config).await
    }

    async fn send_get_recent_trades(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<Vec<Trade>> {
        let ccxt = self.get_ccxt_handle();

        let trades = Python::attach(|py| {
            let params = (config.unified_symbol.clone(), );
            let trades = ccxt.call_method1(py, "get_recent_trades", params)?;

            let trades = trades.extract::<String>(py);
            if trades.is_err() {
                return Err(anyhow!("get_recent_trade: error  {:?}", trades));
            }

            let trades = trades.unwrap();

            let trades = serde_json::from_str::<Vec<CcxtTrade>>(&trades)?;
            
            Ok(trades)
        })?;

        let mut recent: Vec<Trade> = vec![];

        for t in trades {
            recent.push(t.into());
        }

        Ok(recent)
    }

    async fn get_trades(
        &self,
        config: &MarketConfig,
        start_time: MicroSec,
        end_time: MicroSec,
        page: &RestPage
    ) -> anyhow::Result<(Vec<Trade>, RestPage)> {
        self.capabilities(Some(config)).require(Capability::TradesRange)?;
        self.send_get_trades(RestDispatch(()), config, start_time, end_time, page).await
    }

    async fn send_get_trades(
        &self, _: RestDispatch,
        config: &MarketConfig,
        start_time: MicroSec,
        end_time: MicroSec,
        page: &RestPage
    ) -> anyhow::Result<(Vec<Trade>, RestPage)> {
        let ccxt = self.get_ccxt_handle();

        let trades = Python::attach(|py| {
            let params = (config.unified_symbol.clone(), );
            let trades = ccxt.call_method1(py, "get_trades", params)?;

            let trades = trades.extract::<String>(py);
            if trades.is_err() {
                return Err(anyhow!("get_trade: error  {:?}", trades));
            }
  
            let trades = trades.unwrap();
    
            let trades = serde_json::from_str::<Vec<CcxtTrade>>(&trades)?;
            
            Ok(trades)
        })?;


        let mut recent: Vec<Trade> = vec![];
        for t in trades {
            recent.push(t.into());
        }

        Ok((recent, RestPage::Done))
    }

    async fn get_klines(
        &self,
        config: &MarketConfig,
        start_time: MicroSec,
        end_time: MicroSec,
        page: &RestPage
    )-> anyhow::Result<(Vec<Kline>, RestPage)> {
        self.capabilities(Some(config)).require(Capability::Klines)?;
        self.send_get_klines(RestDispatch(()), config, start_time, end_time, page).await
    }

    async fn send_get_klines(
        &self, _: RestDispatch,
        _config: &MarketConfig,
        _start_time: MicroSec,
        _end_time: MicroSec,
        _page: &RestPage
    )-> anyhow::Result<(Vec<Kline>, RestPage)> {
        anyhow::bail!("adapter missing get_klines implementation")
    }

    fn klines_width(&self) -> i64 { 0 }

    async fn new_order(
        &self,
        config: &MarketConfig,
        side: OrderSide,
        price: Decimal, // when order_type is Market, this value is ignored.
        size: Decimal,
        order_type: OrderType,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        let caps = self.capabilities(Some(config));
        caps.require(match order_type {
            OrderType::Limit => Capability::LimitOrder,
            OrderType::Market => Capability::MarketOrder,
            OrderType::Unknown => anyhow::bail!("unknown order type"),
        })?;
        if client_order_id.is_some() {
            caps.require(Capability::ClientOrderId)?;
        }
        config.check_live_order(
            side, (order_type == OrderType::Limit).then_some(price), size,
            self.get_exchange().is_production(),
        )
            .map_err(|e| crate::common::PreflightFailure(e.to_string()))?;
        let mut orders = self.send_new_order(RestDispatch(()), config, side, price, size, order_type, client_order_id).await?;
        for order in &mut orders {
            config.normalize_order_symbol(order);
        }
        Ok(orders)
    }

    async fn send_new_order(
        &self, _: RestDispatch,
        _config: &MarketConfig,
        _side: OrderSide,
        _price: Decimal, // when order_type is Market, this value is ignored.
        _size: Decimal,
        _order_type: OrderType,
        _client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        anyhow::bail!("adapter missing new_order implementation")
    }
    async fn cancel_order(&self, config: &MarketConfig, order_id: &str) -> anyhow::Result<Order> {
        self.capabilities(Some(config)).require(Capability::CancelOrder)?;
        let mut order = self.send_cancel_order(RestDispatch(()), config, order_id).await?;
        config.normalize_order_symbol(&mut order);
        Ok(order)
    }

    async fn send_cancel_order(&self, _: RestDispatch, _config: &MarketConfig, _order_id: &str) -> anyhow::Result<Order> {
        anyhow::bail!("adapter missing cancel_order implementation")
    }
    /// Read a specific order, including orders that are no longer open.
    async fn lookup_order(&self, config: &MarketConfig, id: &str, by_client: bool) -> anyhow::Result<Option<Order>> {
        let caps = self.capabilities(Some(config));
        caps.require(Capability::OpenOrders)?;
        if by_client { caps.require(Capability::ClientOrderId)?; }
        anyhow::ensure!(!id.is_empty(), "empty order identifier");
        let encoded = url::form_urlencoded::byte_serialize(id.as_bytes()).collect::<String>();
        let mut result = self.send_lookup_order(RestDispatch(()), config, &encoded, by_client).await?;
        if let Some(o) = &mut result {
            config.normalize_order_symbol(o);
            let actual = if by_client { &o.client_order_id } else { &o.order_id };
            anyhow::ensure!(actual == id && o.symbol == config.unified_symbol &&
                o.category == config.trade_category, "mismatched order lookup");
        }
        Ok(result)
    }

    async fn send_lookup_order(&self, _: RestDispatch, _config: &MarketConfig, _id: &str, _by_client: bool) -> anyhow::Result<Option<Order>> {
        anyhow::bail!("adapter missing order lookup")
    }

    async fn open_orders(&self, config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
        self.capabilities(Some(config)).require(Capability::OpenOrders)?;
        let mut orders = self.send_open_orders(RestDispatch(()), config).await?;
        for order in &mut orders {
            config.normalize_order_symbol(order);
        }
        Ok(orders)
    }

    async fn send_open_orders(&self, _: RestDispatch, _config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
        anyhow::bail!("adapter missing open_orders implementation")
    }

    async fn get_account(&self) -> anyhow::Result<AccountCoins> {
        self.capabilities(None).require(Capability::Account)?;
        self.send_get_account(RestDispatch(())).await
    }

    async fn send_get_account(&self, _: RestDispatch) -> anyhow::Result<AccountCoins> {
        anyhow::bail!("adapter missing get_account implementation")
    }

    fn history_web_url(&self, _config: &MarketConfig, _date: MicroSec) -> String {
        String::new()
    }
    fn logdf_to_archivedf(&self, _df: &DataFrame) -> anyhow::Result<DataFrame> {
        anyhow::bail!("adapter missing archive conversion")
    }

    async fn has_web_archive(&self, config: &MarketConfig, date: MicroSec) -> anyhow::Result<bool> {
        self.capabilities(Some(config)).require(Capability::Archive)?;
        let url = self.history_web_url(config, date);
        anyhow::ensure!(!url.is_empty(), "adapter missing archive URL");
        let result = check_exist(url.as_str()).await;
    
        if result.is_err() {
            log::info!("archive not found: url = {}", url);
            return Ok(false);
        }
    
        Ok(result.unwrap())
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
        self.capabilities(Some(config)).require(Capability::Archive)?;
        let url = self.history_web_url(config, date);
        anyhow::ensure!(!url.is_empty(), "adapter missing archive URL");

        let tmp_dir = tempdir().with_context(|| "create tmp dir error")?;

        let file_path = log_download_tmp(&url, tmp_dir.path(), f)
            .await
            .with_context(|| format!("log_download_tmp error {}->{:?}", url, tmp_dir))?;

        let file_path = PathBuf::from(file_path);

        let suffix = file_path.extension().unwrap_or_default();
        let suffix = suffix.to_ascii_lowercase();

        if suffix == "gz" || suffix == "csv" || suffix == "zip" {
            log::debug!("read log csv to df");
            let df = csv_to_df(&file_path)?;

            let mut archive_df = self.logdf_to_archivedf(&df)?;
            log::debug!("archive df shape={:?}", archive_df.shape());

            log::debug!("store paquet");
            let rec = df_to_parquet(&mut archive_df, &parquet_file)?;
            log::debug!("done {} [rec]", rec);

            return Ok(rec)
        }

        Err(anyhow!("Unknown file type {:?}", file_path))
    }



}


pub async fn do_rest_request(
    method: Method,
    url: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> anyhow::Result<String> {
    let client = reqwest::Client::new();

    let mut request_builder = client.request(method.clone(), url)
        .timeout(std::time::Duration::from_secs(30));

    // make request builder as a common function.
    for (key, value) in headers {
        request_builder = request_builder.header(key, value);
    }

    if body != "" {
        request_builder = request_builder.body(body.to_string());
    }

    request_builder = request_builder
        .header("User-Agent", "Mozilla/5.0")
        .header("Accept", "text/html");

    let response = request_builder
        .send()
        .await
        .with_context(|| format!("URL get error {url:}"))?;

    if response.status().as_str() == "200" {
        let body = response
            .text()
            .await
            .with_context(|| format!("response text error"))?;

        return Ok(body);
    }

    // -----------other errors---------------
    let status = response.status();
    match status {
        StatusCode::NOT_FOUND => {
            log::error!("NOT FOUND url={}, {}", url, body);
            println!("NOT FOUND url={}, {}", url, body);
        },
        StatusCode::FORBIDDEN |
        StatusCode::UNAUTHORIZED => {
            log::error!("AUTH ERROR url={}, {}", url, body);
            println!("AUTH ERROR url={}, {}", url, body);
            println!("Please check access key and token");
        }
        _ => {
            let code = status.as_u16();

            if code == 10001 {
                print!("status code 10001. please check access key and token");
                log::error!("status code 10001. please check access key and token");
            } 

            log::error!("request error code={} / body={}", status, body)
        }
    }

    Err(anyhow!(
        "Response code = {} / download size {:?} / method({:?}) /  response body = {}",
        response.status().as_str(),
        response.content_length(),
        method,
        &body,
    ))
}

pub async fn rest_get(
    server: &str,
    path: &str,
    headers: Vec<(&str, &str)>,
    param: Option<&str>,
    body: Option<&str>,
) -> anyhow::Result<String> {
    let mut url = format!("{}{}", server, path);
    if param.is_some() {
        url = format!("{}?{}", url, param.unwrap());
    }

    let body_string = match body {
        Some(b) => b,
        None => "",
    };

    do_rest_request(Method::GET, &url, headers, body_string).await
}

pub async fn rest_post(
    server: &str,
    path: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> anyhow::Result<String> {
    let url = format!("{}{}", server, path);

    do_rest_request(Method::POST, &url, headers, body).await
}

pub async fn rest_delete(
    server: &str,
    path: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> anyhow::Result<String> {
    let url = format!("{}{}", server, path);

    do_rest_request(Method::DELETE, &url, headers, body).await
}

pub async fn rest_put(
    server: &str,
    path: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> anyhow::Result<String> {
    let url = format!("{}{}", server, path);

    do_rest_request(Method::PUT, &url, headers, body).await
}

pub async fn check_exist(url: &str) -> anyhow::Result<bool> {
    let client = reqwest::Client::new();

    let response = client
        .head(url)
        .header("User-Agent", "Mozilla/5.0")
        .header("Accept", "text/html")
        .send()
        .await
        .with_context(|| format!("URL get error {}", url))?;

    log::debug!(
        "Response code = {} / download size {}",
        response.status().as_str(),
        response.content_length().unwrap()
    );

    anyhow::ensure!(
        response.status().as_str() == "200",
        "URL get response error {}/code={}",
        url,
        response.status()
    );

    Ok(true)
}

// TODO: remove this function
async fn has_archive<F>(date: MicroSec, f: &F) -> bool
where
    F: Fn(MicroSec) -> String,
{
    let url = f(date);

    let result = check_exist(url.as_str()).await;

    if result.is_err() {
        return false;
    }

    result.unwrap()
}

// TODO: remove this function (move to )
pub async fn latest_archive_date<F>(f: &F) -> Result<MicroSec, String>
where
    F: Fn(MicroSec) -> String,
{
    let mut latest = TODAY();
    let mut i = 0;

    loop {
        let has_archive = has_archive(latest, f).await;

        if has_archive {
            log::debug!("latest archive date = {}({})", time_string(latest), latest);
            return Ok(latest);
        }

        latest -= DAYS(1);
        i += 1;

        if 5 < i {
            return Err(format!("get_latest_archive max retry error"));
        }
    }
}

#[cfg(test)]
mod test_exchange {
    use crate::net::rest_get;

    #[tokio::test]
    async fn test_rest_get_err() -> anyhow::Result<()> {
        let r = rest_get(
            "https://example.com",
            "/api/v3/trades?symbol=BTCBUSD&limit=5",
            vec![],
            None,
            None,
        )
        .await;

        println!("{:?}", r);

        Ok(())
    }
}
