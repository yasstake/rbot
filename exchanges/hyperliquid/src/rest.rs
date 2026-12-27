// Copyright(c) 2026. yasstake. All rights reserved.

use anyhow::Context as _;
use rbot_lib::common::{
    matches_ccxt_market, BoardTransfer, ExchangeConfig, Kline, MarketConfig, MicroSec, FLOOR_SEC,
    MICRO_SECOND,
};
use rbot_lib::net::{rest_query, Capabilities, RestApi, RestDispatch, RestPage};
use serde::de::DeserializeOwned;

use crate::message::{HyperliquidBook, HyperliquidCandle};

/// Categories this adapter serves. HIP-3 builder markets are not in the catalog yet.
const CATEGORIES: [&str; 2] = ["linear", "spot"];
const KLINE_SEC: i64 = 60;

pub struct HyperliquidRestApi {
    server_config: ExchangeConfig,
}

impl HyperliquidRestApi {
    pub fn new(server_config: &ExchangeConfig) -> Self {
        Self {
            server_config: server_config.clone(),
        }
    }

    async fn info<T: DeserializeOwned>(&self, body: serde_json::Value) -> anyhow::Result<T> {
        let host = self.server_config.get_public_api();
        let text = rest_query(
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
        let Some(c) = config else {
            // Account-wide operations arrive with order support (phase 3).
            return caps;
        };
        if !exchange.eq_ignore_ascii_case(&c.exchange_name)
            || !matches_ccxt_market(c)
            || !CATEGORIES.contains(&c.trade_category.as_str())
        {
            return caps;
        }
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
}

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
            // Orders arrive in a later phase.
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
}
