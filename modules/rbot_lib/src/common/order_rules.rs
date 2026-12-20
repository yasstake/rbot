//! Offline checks shared by simulation, live sessions and the REST dispatch boundary.
use super::{get_market_config, get_orderbook, MarketConfig, OrderBookList, OrderSide};
use anyhow::{ensure, Context, Result};
use rust_decimal::Decimal;

pyo3::create_exception!(rbot, OrderValidationError, pyo3::exceptions::PyValueError);

/// Marks failures known to precede the transport, even when the board changes
/// between the session check and the adapter check.
#[derive(Debug)]
pub struct PreflightFailure(pub String);

impl std::fmt::Display for PreflightFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PreflightFailure {}

fn check_step(value: Decimal, step: Decimal, field: &str) -> Result<()> {
    ensure!(step > Decimal::ZERO, "invalid {field}_unit={step}");
    ensure!(
        value > Decimal::ZERO,
        "{field} must be positive, got {value}"
    );
    ensure!(
        value.checked_rem(step) == Some(Decimal::ZERO),
        "{field}={value} must be a multiple of {field}_unit={step}"
    );
    Ok(())
}

impl MarketConfig {
    pub fn check_size(&self, side: OrderSide, size: Decimal) -> Result<()> {
        ensure!(side != OrderSide::Unknown, "unknown order side");
        check_step(size, self.size_unit, "size")?;
        ensure!(
            self.min_size >= Decimal::ZERO && size >= self.min_size,
            "size={size} below min_size={}",
            self.min_size
        );
        Ok(())
    }

    pub fn check_cost(&self, price: Decimal, size: Decimal) -> Result<()> {
        ensure!(price > Decimal::ZERO, "positive reference price required");
        let Some(min) = self.min_cost else {
            return Ok(());
        };
        ensure!(min >= Decimal::ZERO, "invalid min_cost={min}");
        let contract = self.contract_size.unwrap_or(Decimal::ONE);
        ensure!(contract > Decimal::ZERO, "invalid contract_size={contract}");
        let cost = size
            .checked_mul(contract)
            .and_then(|v| v.checked_mul(price))
            .context("order cost overflow")?;
        ensure!(
            cost >= min,
            "{} cost={cost} below min_cost={min} {}",
            self.unified_symbol,
            self.quote_currency
        );
        Ok(())
    }

    pub fn check_limit(&self, side: OrderSide, price: Decimal, size: Decimal) -> Result<()> {
        self.check_size(side, size)?;
        check_step(price, self.price_unit, "price")?;
        if let Some(step) = self.sig_fig_step(price) {
            ensure!(
                price.checked_rem(step) == Some(Decimal::ZERO),
                "price={price} has more than {} significant figures",
                self.price_sig_figs.unwrap_or_default()
            );
        }
        self.check_cost(price, size)
    }

    pub fn check_live_order(
        &self,
        side: OrderSide,
        price: Option<Decimal>,
        size: Decimal,
        production: bool,
    ) -> Result<()> {
        // The Python configuration is mutable. A custom tick must not weaken live rules.
        if let Ok(m) = get_market_config(&self.exchange_name, &self.unified_symbol) {
            ensure!(
                m.price_unit == self.price_unit
                    && m.size_unit == self.size_unit
                    && m.min_size == self.min_size
                    && m.min_cost == self.min_cost
                    && m.contract_size == self.contract_size
                    && m.price_sig_figs == self.price_sig_figs,
                "order rules differ from embedded catalog for {}",
                self.unified_symbol
            );
        }
        if let Some(limit) = price {
            return self.check_limit(side, limit, size);
        }
        self.check_size(side, size)?;
        if self.min_cost.unwrap_or_default() != Decimal::ZERO {
            let book = get_orderbook(&OrderBookList::make_path(self))
                .context("min_cost requires a synchronized order book")?;
            self.check_cost(book.market_reference_price(side, Some(production))?, size)?;
        }
        Ok(())
    }
}
