// Copyright(c) 2026. yasstake. All rights reserved.

use std::collections::HashMap;

use anyhow::Context as _;
use once_cell::sync::Lazy;
use rbot_lib::common::{
    matches_ccxt_market, AccountCoins, BoardTransfer, ExchangeConfig, Kline, MarketConfig,
    MicroSec, Order, OrderSide, OrderType, FLOOR_SEC, MICRO_SECOND, NOW,
};
use rbot_lib::net::{rest_post, Capabilities, RestApi, RestDispatch, RestPage};
use rbot_wallet::hyperliquid::{
    exchange_request, sign_l1_action, wire_decimal, Action, CancelWire, Grouping, OrderTypeWire,
    OrderWire, Tif,
};
use rbot_wallet::{EvmWallet, NonceCounter};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;

use crate::message::{HyperliquidBook, HyperliquidCandle};
use crate::trading;

/// One nonce sequence for the process. Hyperliquid wants one API wallet per
/// process, and a shared counter keeps two exchange objects from colliding.
static NONCE: Lazy<NonceCounter> = Lazy::new(NonceCounter::new);

/// Categories this adapter serves. HIP-3 builder markets are not in the catalog yet.
const CATEGORIES: [&str; 2] = ["linear", "spot"];
const KLINE_SEC: i64 = 60;

pub struct HyperliquidRestApi {
    server_config: ExchangeConfig,
    /// Coin name -> asset id, loaded from `meta` / `spotMeta` on first use.
    assets: tokio::sync::Mutex<Option<HashMap<String, u32>>>,
}

impl HyperliquidRestApi {
    pub fn new(server_config: &ExchangeConfig) -> Self {
        Self {
            server_config: server_config.clone(),
            assets: tokio::sync::Mutex::new(None),
        }
    }

    /// Account address: `HYPERLIQUID_API_KEY`. Queries use it.
    pub fn user(&self) -> anyhow::Result<String> {
        let user = self.server_config.get_api_key().extract();
        anyhow::ensure!(!user.is_empty(), "set HYPERLIQUID_API_KEY to the account address");
        Ok(user.to_ascii_lowercase())
    }

    /// API wallet: `HYPERLIQUID_API_SECRET`. It signs, and cannot withdraw.
    fn wallet(&self) -> anyhow::Result<EvmWallet> {
        let key = self.server_config.get_api_secret().extract();
        anyhow::ensure!(!key.is_empty(), "set HYPERLIQUID_API_SECRET to the API wallet private key");
        EvmWallet::from_private_key(&key)
    }

    pub async fn asset_id(&self, coin: &str) -> anyhow::Result<u32> {
        let mut cache = self.assets.lock().await;
        if cache.is_none() {
            let meta = self.info::<serde_json::Value>(serde_json::json!({"type": "meta"})).await?;
            let spot = self.info::<serde_json::Value>(serde_json::json!({"type": "spotMeta"})).await?;
            *cache = Some(trading::asset_ids(meta, spot)?);
        }
        cache
            .as_ref()
            .and_then(|ids| ids.get(coin).copied())
            .with_context(|| format!("Hyperliquid has no asset {coin}"))
    }

    /// Sign and send an L1 action to `/exchange`.
    async fn exchange(&self, action: &Action) -> anyhow::Result<serde_json::Value> {
        let wallet = self.wallet()?;
        let nonce = NONCE.next()?;
        let mainnet = self.server_config.is_production();
        let signature = sign_l1_action(&wallet, action, None, nonce, None, mainnet)?;
        let body = exchange_request(action, nonce, &signature, None, None);
        let text = rest_post(
            &self.server_config.get_private_api(),
            "/exchange",
            vec![("Content-Type", "application/json")],
            &body.to_string(),
        )
        .await
        .context("Hyperliquid exchange request")?;
        serde_json::from_str(&text).with_context(|| format!("Hyperliquid exchange response {text}"))
    }

    async fn info<T: DeserializeOwned>(&self, body: serde_json::Value) -> anyhow::Result<T> {
        let host = self.server_config.get_public_api();
        let text = rest_post(
            &host,
            "/info",
            vec![("Content-Type", "application/json")],
            &body.to_string(),
        )
        .await
        .with_context(|| format!("Hyperliquid info request {}", body["type"]))?;
        serde_json::from_str(&text)
            .with_context(|| format!("Hyperliquid info response {}", body["type"]))
    }
}

/// `candleSnapshot` request body for `[start, end)` in microseconds.
pub(crate) fn candle_request(coin: &str, start: MicroSec, end: MicroSec) -> serde_json::Value {
    serde_json::json!({
        "type": "candleSnapshot",
        "req": {
            "coin": coin,
            "interval": "1m",
            "startTime": start / 1_000,
            "endTime": end / 1_000,
        }
    })
}

/// Next page after a batch of ascending klines, or `Done` at the end.
pub(crate) fn next_kline_page(klines: &[Kline], start: MicroSec, end: MicroSec) -> RestPage {
    match klines.last() {
        Some(last) => {
            let next = last.timestamp + KLINE_SEC * MICRO_SECOND;
            if next < end && next > start {
                RestPage::Time(next)
            } else {
                RestPage::Done
            }
        }
        None => RestPage::Done,
    }
}

impl RestApi for HyperliquidRestApi {
    fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
        use rbot_lib::net::Capability::*;
        let exchange = self.server_config.get_exchange_name();
        let caps = Capabilities::new(&exchange, config);
        // Orders are verified on testnet only; mainnet follows in phase 5.
        let trading = !self.server_config.is_production();
        let Some(c) = config else {
            return if trading { caps.enable(&[Account, UserStream]) } else { caps };
        };
        if !exchange.eq_ignore_ascii_case(&c.exchange_name)
            || !matches_ccxt_market(c)
            || !CATEGORIES.contains(&c.trade_category.as_str())
        {
            return caps;
        }
        let caps = if !trading {
            caps
        } else if c.trade_category == "linear" {
            caps.enable(&[LimitOrder, MarketOrder, CancelOrder, OpenOrders, ClientOrderId, Account, UserStream])
        } else {
            // Spot pairs are `@<index>` names, and the indexes differ between
            // mainnet and testnet (HYPE/USDC is @107 on mainnet, @1035 on
            // testnet), while the catalog holds mainnet names. Spot orders wait
            // for phase 5, which resolves pairs by token name.
            const SPOT: &str = "spot pair indexes differ on testnet; spot orders come in a later phase";
            caps.enable(&[Account, UserStream])
                .reject(LimitOrder, SPOT)
                .reject(MarketOrder, SPOT)
                .reject(CancelOrder, SPOT)
                .reject(OpenOrders, SPOT)
                .reject(ClientOrderId, SPOT)
        };
        caps.enable(&[BoardSnapshot, BoardStream, TradeStream, Klines])
            .reject(Archive, "Hyperliquid has no public trade archive; record with the market stream and use archive_recorded() or import_node_fills()")
            .reject(RecentTrades, "Hyperliquid has no public recent-trades REST endpoint")
            .reject(TradesRange, "only candle-based range backfill is available")
            .reject(SwapQuote, "order book exchange")
    }

    fn get_exchange(&self) -> ExchangeConfig {
        self.server_config.clone()
    }

    async fn send_get_board_snapshot(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
    ) -> anyhow::Result<BoardTransfer> {
        let book: HyperliquidBook = self
            .info(serde_json::json!({"type": "l2Book", "coin": config.trade_symbol}))
            .await?;
        anyhow::ensure!(
            book.coin == config.trade_symbol,
            "book for unexpected coin {}",
            book.coin
        );
        Ok(book.into())
    }

    async fn send_get_klines(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        start_time: MicroSec,
        end_time: MicroSec,
        page: &RestPage,
    ) -> anyhow::Result<(Vec<Kline>, RestPage)> {
        let start = match page {
            RestPage::Time(t) => *t,
            RestPage::Done => anyhow::bail!("call with RestPage::Done"),
            _ => FLOOR_SEC(start_time, KLINE_SEC),
        };
        if end_time <= start {
            return Ok((vec![], RestPage::Done));
        }
        let candles: Vec<HyperliquidCandle> = self
            .info(candle_request(&config.trade_symbol, start, end_time))
            .await?;
        let mut klines: Vec<Kline> = candles.into_iter().map(Kline::from).collect();
        klines.sort_by_key(|k| k.timestamp);
        klines.retain(|k| k.timestamp >= start && k.timestamp < end_time);
        let next = next_kline_page(&klines, start, end_time);
        Ok((klines, next))
    }

    fn klines_width(&self) -> i64 {
        KLINE_SEC
    }

    async fn send_new_order(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        side: OrderSide,
        price: Decimal,
        size: Decimal,
        order_type: OrderType,
        client_order_id: Option<&str>,
    ) -> anyhow::Result<Vec<Order>> {
        let coin = config.trade_symbol.as_str();
        let asset = self.asset_id(coin).await?;
        let (price, tif) = match order_type {
            OrderType::Limit => (price, Tif::Gtc),
            OrderType::Market => {
                let book = self.get_board_snapshot(config).await?;
                let best = match side {
                    OrderSide::Buy => book.asks.first(),
                    _ => book.bids.first(),
                }
                .map(|item| item.price)
                .context("empty order book")?;
                (config.round_price(trading::market_order_price(side, best)?)?, Tif::Ioc)
            }
            OrderType::Unknown => anyhow::bail!("unknown order type"),
        };
        let cloid = client_order_id.map(trading::register_client_id);
        let action = Action::Order {
            orders: vec![OrderWire {
                a: asset,
                b: side == OrderSide::Buy,
                p: wire_decimal(price),
                s: wire_decimal(size),
                r: false,
                t: OrderTypeWire::Limit { tif },
                c: cloid,
            }],
            grouping: Grouping::Na,
        };
        let reply = self.exchange(&action).await?;
        let placed = trading::PlacedOrder {
            coin,
            side,
            order_type,
            price,
            size,
            client_order_id: client_order_id.unwrap_or(""),
            now: NOW(),
        };
        Ok(vec![trading::parse_order_reply(&reply, &placed)?])
    }

    async fn send_cancel_order(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
        order_id: &str,
    ) -> anyhow::Result<Order> {
        let oid: u64 = order_id.parse().context("Hyperliquid order ids are numbers")?;
        let asset = self.asset_id(&config.trade_symbol).await?;
        let reply = self.exchange(&Action::Cancel { cancels: vec![CancelWire { a: asset, o: oid }] }).await?;
        trading::check_cancel_reply(&reply)?;
        self.query_order(serde_json::json!(oid))
            .await?
            .context("canceled order not found")
    }

    async fn send_lookup_order(
        &self,
        _: RestDispatch,
        _config: &MarketConfig,
        id: &str,
        by_client: bool,
    ) -> anyhow::Result<Option<Order>> {
        let key = if by_client {
            // lookup_order form-encodes the id for URL-based adapters; undo it.
            let raw = url::form_urlencoded::parse(format!("id={id}").as_bytes())
                .next()
                .map(|(_, v)| v.into_owned())
                .unwrap_or_default();
            serde_json::json!(trading::register_client_id(&raw))
        } else {
            serde_json::json!(id.parse::<u64>().context("Hyperliquid order ids are numbers")?)
        };
        self.query_order(key).await
    }

    async fn send_open_orders(&self, _: RestDispatch, config: &MarketConfig) -> anyhow::Result<Vec<Order>> {
        // Partly filled orders get their price and fees from the fills, like
        // lookups, re-read until both requests agree.
        let user = self.user()?;
        let mut last = None;
        for _ in 0..LOOKUP_ATTEMPTS {
            let raw = self
                .info(serde_json::json!({"type": "frontendOpenOrders", "user": user}))
                .await?;
            let mut orders = trading::parse_open_orders(raw, &config.trade_symbol)?;
            let Some(since) = orders.iter().filter(|o| !o.execute_size.is_zero()).map(|o| o.create_time).min() else {
                return Ok(orders);
            };
            let fills = self.fills_since(&user, since).await?;
            match trading::complete_open_orders(fills, &mut orders) {
                Ok(()) => return Ok(orders),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap())
    }

    async fn send_get_account(&self, _: RestDispatch) -> anyhow::Result<AccountCoins> {
        let user = self.user()?;
        let perp = self.info(serde_json::json!({"type": "clearinghouseState", "user": user})).await?;
        let spot = self.info(serde_json::json!({"type": "spotClearinghouseState", "user": user})).await?;
        trading::parse_account(perp, spot)
    }
}

impl HyperliquidRestApi {
    /// `orderStatus` by oid (number) or cloid (hex string).
    ///
    /// orderStatus has sizes only; price and fees come from the order's fills
    /// since it was placed. The two are separate requests, so a fill can land
    /// in between; both are read again (a few times) until they agree. A short
    /// sum is an error, never a guess.
    async fn query_order(&self, oid: serde_json::Value) -> anyhow::Result<Option<Order>> {
        let user = self.user()?;
        let mut last = None;
        for _ in 0..LOOKUP_ATTEMPTS {
            let raw = self
                .info(serde_json::json!({"type": "orderStatus", "user": user, "oid": oid}))
                .await?;
            let Some(mut order) = trading::parse_order_status(raw)? else {
                return Ok(None);
            };
            if order.execute_size.is_zero() {
                return Ok(Some(order));
            }
            let fills = self.fills_since(&user, order.create_time).await?;
            match trading::complete_fills(trading::fills_of(fills, order.order_id.parse()?)?, &mut order) {
                Ok(()) => return Ok(Some(order)),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap())
    }

    /// `userFillsByTime` from `create_time` (µs) on, one row per fill.
    /// Each response holds at most `FILLS_PAGE` fills, oldest first, so full
    /// pages are followed from the time of their last fill (that millisecond
    /// again, so none are skipped; repeats are dropped by tid).
    async fn fills_since(&self, user: &str, create_time: i64) -> anyhow::Result<serde_json::Value> {
        let mut start = create_time / 1_000;
        let mut pages = Vec::new();
        loop {
            let page = self
                .info(serde_json::json!({
                    "type": "userFillsByTime",
                    "user": user,
                    "startTime": start,
                    "aggregateByTime": false,
                }))
                .await?;
            let next = trading::next_fills_page(&page, start, FILLS_PAGE)?;
            pages.push(page);
            match next {
                Some(t) if pages.len() < FILLS_PAGES => start = t,
                Some(_) => anyhow::bail!("more than {} fills since the order was placed", FILLS_PAGE * FILLS_PAGES),
                None => return trading::merge_fill_pages(pages),
            }
        }
    }
}

/// Fills per `userFillsByTime` response, and the most pages a lookup reads.
const FILLS_PAGE: usize = 2_000;
const FILLS_PAGES: usize = 10;

/// How often a lookup re-reads order and fills before giving up on them agreeing.
const LOOKUP_ATTEMPTS: usize = 3;

#[cfg(test)]
mod tests {
    use super::*;
    use rbot_lib::common::get_market_config;
    use rbot_lib::net::{Capability, Support};
    use rust_decimal::Decimal;

    fn api() -> HyperliquidRestApi {
        HyperliquidRestApi::new(&ExchangeConfig::open("hyperliquid", true).unwrap())
    }

    #[test]
    fn capabilities_for_catalog_markets() {
        let api = api();
        for symbol in ["BTC/USDC:USDC", "HYPE/USDC"] {
            let config = get_market_config("hyperliquid", symbol).unwrap();
            let caps = api.capabilities(Some(&config));
            for op in [Capability::BoardSnapshot, Capability::BoardStream, Capability::TradeStream, Capability::Klines] {
                assert_eq!(caps.support(op), Support::Supported, "{symbol} {op:?}");
            }
            assert_eq!(caps.backfill().unwrap(), Capability::Klines);
            for op in [Capability::Archive, Capability::RecentTrades, Capability::TradesRange] {
                assert!(matches!(caps.support(op), Support::Unsupported(_)), "{symbol} {op:?}");
            }
            // Mainnet orders are verified in a later phase.
            for op in [Capability::LimitOrder, Capability::MarketOrder, Capability::Account] {
                assert_eq!(caps.support(op), Support::Unverified, "{symbol} {op:?}");
            }
        }
        // A tampered config is not trusted.
        let mut config = get_market_config("hyperliquid", "BTC/USDC:USDC").unwrap();
        config.trade_symbol = "ETH".into();
        assert_eq!(api.capabilities(Some(&config)).support(Capability::BoardStream), Support::Unverified);
        assert_eq!(api.capabilities(None).support(Capability::Account), Support::Unverified);
    }

    #[test]
    fn testnet_enables_orders() {
        let api = HyperliquidRestApi::new(&ExchangeConfig::open("hyperliquid", false).unwrap());
        let config = get_market_config("hyperliquid", "BTC/USDC:USDC").unwrap();
        let caps = api.capabilities(Some(&config));
        use Capability::*;
        for op in [LimitOrder, MarketOrder, CancelOrder, OpenOrders, ClientOrderId, Account, UserStream] {
            assert_eq!(caps.support(op), Support::Supported, "{op:?}");
        }
        for op in [Positions, Funding, Leverage, ScheduleCancel] {
            assert_eq!(caps.support(op), Support::Unverified, "{op:?}");
        }
        // spot pair names come from mainnet, so spot orders wait
        let spot = api.capabilities(Some(&get_market_config("hyperliquid", "HYPE/USDC").unwrap()));
        for op in [LimitOrder, MarketOrder, CancelOrder, OpenOrders, ClientOrderId] {
            assert!(matches!(spot.support(op), Support::Unsupported(_)), "{op:?}");
        }
        assert_eq!(spot.support(UserStream), Support::Supported);
        assert_eq!(api.capabilities(None).support(Account), Support::Supported);
        assert_eq!(api.capabilities(None).support(UserStream), Support::Supported);
    }

    #[test]
    fn candle_paging() {
        let body = candle_request("BTC", 1_754_450_940_000_000, 1_754_451_000_000_000);
        assert_eq!(body["req"]["startTime"], 1_754_450_940_000u64);
        assert_eq!(body["req"]["endTime"], 1_754_451_000_000u64);
        assert_eq!(body["req"]["interval"], "1m");

        let minute = 60 * MICRO_SECOND;
        let k = |t| Kline::new(t, Decimal::ONE, Decimal::ONE, Decimal::ONE, Decimal::ONE, Decimal::ONE);
        let start = 1_000 * minute;
        let end = 2_000 * minute;
        assert_eq!(next_kline_page(&[k(start), k(start + minute)], start, end), RestPage::Time(start + 2 * minute));
        assert_eq!(next_kline_page(&[k(end - minute)], start, end), RestPage::Done);
        assert_eq!(next_kline_page(&[], start, end), RestPage::Done);
        // A page that does not advance stops instead of looping.
        assert_eq!(next_kline_page(&[k(start - 2 * minute)], start, end), RestPage::Done);
    }

    #[test]
    fn exchange_config_has_websocket() {
        for production in [true, false] {
            let server = ExchangeConfig::open("hyperliquid", production).unwrap();
            assert!(server.get_public_ws_server().starts_with("wss://"));
            assert!(server.get_public_api().starts_with("https://api.hyperliquid"));
        }
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn live_board_and_klines() {
        let api = api();
        let config = get_market_config("hyperliquid", "BTC/USDC:USDC").unwrap();
        let board = api.get_board_snapshot(&config).await.unwrap();
        assert!(!board.bids.is_empty() && !board.asks.is_empty());
        let end = rbot_lib::common::NOW();
        let (klines, _) = api.get_klines(&config, end - 3_600 * MICRO_SECOND, end, &RestPage::New).await.unwrap();
        assert!(!klines.is_empty());
    }

    /// Testnet only: a resting buy 20% under the best bid, looked up, listed
    /// and cancelled. Needs HYPERLIQUID_API_KEY / HYPERLIQUID_API_SECRET for
    /// a testnet account with an approved API wallet and some test USDC.
    #[ignore = "requires testnet API keys and network access"]
    #[tokio::test]
    async fn live_testnet_limit_order_round_trip() {
        use rbot_lib::common::{OrderSide, OrderStatus, OrderType};
        let api = HyperliquidRestApi::new(&ExchangeConfig::open("hyperliquid", false).unwrap());
        assert!(!api.get_exchange().is_production());
        let config = api.get_exchange().open_market("ETH/USDC:USDC").unwrap();
        let book = api.get_board_snapshot(&config).await.unwrap();
        let price = config.round_price(book.bids[0].price * Decimal::new(8, 1)).unwrap();
        let size = config.round_size(Decimal::new(20, 0) / price + config.size_unit).unwrap();
        let placed = api
            .new_order(&config, OrderSide::Buy, price, size, OrderType::Limit, Some("rbot-test-0001"))
            .await
            .unwrap();
        let oid = placed[0].order_id.clone();
        assert_eq!(placed[0].status, OrderStatus::New);
        let found = api.lookup_order(&config, "rbot-test-0001", true).await.unwrap().unwrap();
        assert_eq!(found.order_id, oid);
        assert!(api.open_orders(&config).await.unwrap().iter().any(|o| o.order_id == oid));
        let canceled = api.cancel_order(&config, &oid).await.unwrap();
        assert_eq!(canceled.status, OrderStatus::Canceled);
        assert!(!api.get_account().await.unwrap().coins.is_empty());
    }
}
