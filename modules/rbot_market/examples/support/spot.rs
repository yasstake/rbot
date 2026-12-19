//! Support for generated examples only. Never linked into the Python extension.
use anyhow::{ensure, Result};
use rbot_lib::{
    common::{BoardTransfer, ExchangeConfig, FeeType, MarketConfig},
    net::{Capabilities, Capability, RestApi, RestDispatch},
};
use rust_decimal::Decimal;

pub struct Snapshot {
    pub symbol: String,
    pub update_id: u64,
    pub timestamp_us: i64,
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

impl Snapshot {
    fn into_board(self, config: &MarketConfig) -> Result<BoardTransfer> {
        ensure!(self.symbol == config.trade_symbol, "wrong native symbol");
        ensure!(
            self.update_id > 0 && self.timestamp_us > 0,
            "missing depth metadata"
        );
        ensure!(!self.bids.is_empty() && !self.asks.is_empty(), "empty book");
        ensure!(
            self.bids
                .iter()
                .chain(&self.asks)
                .all(|(p, q)| *p > Decimal::ZERO && *q > Decimal::ZERO),
            "invalid level"
        );
        ensure!(
            self.bids.windows(2).all(|w| w[0].0 > w[1].0)
                && self.asks.windows(2).all(|w| w[0].0 < w[1].0),
            "unsorted or duplicate level"
        );
        ensure!(self.bids[0].0 < self.asks[0].0, "crossed or locked book");
        let mut b = BoardTransfer::new();
        b.snapshot = true;
        b.first_update_id = self.update_id;
        b.last_update_id = self.update_id;
        b.last_update_time = self.timestamp_us;
        for bid in self.bids {
            b.insert_bid(&bid);
        }
        for ask in self.asks {
            b.insert_ask(&ask);
        }
        Ok(b)
    }
}

pub fn market(
    venue: &str,
    symbol: &str,
    native: &str,
    tick: f64,
    step: f64,
    minimum: f64,
) -> MarketConfig {
    let (base, quote) = symbol.split_once('/').expect("expected CCXT BASE/QUOTE");
    MarketConfig::new(
        symbol,
        venue,
        "spot",
        native,
        base,
        quote,
        quote,
        "",
        tick,
        step,
        minimum,
        0.0,
        0.0,
        FeeType::Home,
    )
}

pub struct Adapter;

impl RestApi for Adapter {
    fn get_exchange(&self) -> ExchangeConfig {
        ExchangeConfig::new(super::VENUE, false, "", "", "", "", "")
    }

    fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
        let caps = Capabilities::new(super::VENUE, config);
        if config.is_some_and(|c| c == &super::market()) {
            caps.enable(&[Capability::BoardSnapshot])
        } else {
            caps
        }
    }

    async fn send_get_board_snapshot(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
    ) -> Result<BoardTransfer> {
        super::snapshot()?.into_board(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbot_lib::{
        common::{OrderSide, OrderType},
        net::{Support, UnsupportedOperation},
    };

    #[tokio::test]
    async fn snapshot_is_the_only_enabled_operation() -> Result<()> {
        let c = super::super::market();
        let caps = Adapter.capabilities(Some(&c));
        for &op in Capability::ALL {
            assert_eq!(
                caps.support(op) == Support::Supported,
                op == Capability::BoardSnapshot
            );
            assert_eq!(Adapter.capabilities(None).support(op), Support::Unverified);
        }
        let book = Adapter.get_board_snapshot(&c).await?;
        assert!(book.snapshot);
        assert!(book.first_update_id > 0);
        assert_eq!(book.first_update_id, book.last_update_id);
        assert!(book.last_update_time > 0);
        assert!(book.bids[0].price < book.asks[0].price);
        Ok(())
    }

    #[tokio::test]
    async fn wrong_market_and_trading_are_refused() -> Result<()> {
        let c = super::super::market();
        for field in ["venue", "category", "native", "ccxt"] {
            let mut wrong = c.clone();
            match field {
                "venue" => wrong.exchange_name.push_str("_other"),
                "category" => wrong.trade_category = "linear".into(),
                "native" => wrong.trade_symbol.push_str("_other"),
                _ => wrong.unified_symbol.push_str(":JPY"),
            }
            assert!(Adapter
                .get_board_snapshot(&wrong)
                .await
                .unwrap_err()
                .is::<UnsupportedOperation>());
        }
        for kind in [OrderType::Limit, OrderType::Market] {
            let err = Adapter
                .new_order(&c, OrderSide::Sell, Decimal::ONE, Decimal::ONE, kind, None)
                .await
                .unwrap_err();
            assert!(err.is::<UnsupportedOperation>());
        }
        assert!(Adapter
            .cancel_order(&c, "42")
            .await
            .unwrap_err()
            .is::<UnsupportedOperation>());
        assert!(Adapter
            .get_account()
            .await
            .unwrap_err()
            .is::<UnsupportedOperation>());
        Ok(())
    }

    #[test]
    fn malformed_snapshot_is_rejected() -> Result<()> {
        let c = super::super::market();
        let mut row = super::super::snapshot()?;
        row.symbol.push_str("_other");
        assert!(row.into_board(&c).is_err());
        let mut row = super::super::snapshot()?;
        row.asks.clear();
        assert!(row.into_board(&c).is_err());
        let mut row = super::super::snapshot()?;
        row.bids[0].0 = row.asks[0].0;
        assert!(row.into_board(&c).is_err());
        let mut row = super::super::snapshot()?;
        row.bids[0].1 = Decimal::ZERO;
        assert!(row.into_board(&c).is_err());
        let mut row = super::super::snapshot()?;
        row.update_id = 0;
        assert!(row.into_board(&c).is_err());
        Ok(())
    }
}
