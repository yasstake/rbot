use crate::common::MarketConfig;
use pyo3::{prelude::*, types::PyDict};

macro_rules! operations {
    ($($variant:ident => $name:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Capability { $($variant),+ }
        impl Capability {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub fn name(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }
        }
    }
}
operations! {
    Archive => "archive", TradesRange => "trades_range", Klines => "klines",
    BoardSnapshot => "board_snapshot", BoardStream => "board_stream",
    RecentTrades => "recent_trades", TradeStream => "trade_stream",
    LimitOrder => "limit_order", MarketOrder => "market_order",
    CancelOrder => "cancel_order", OpenOrders => "open_orders",
    ClientOrderId => "client_order_id", Account => "account",
    UserStream => "user_stream", SwapQuote => "swap_quote",
    Positions => "positions", Funding => "funding", Leverage => "leverage",
    ScheduleCancel => "schedule_cancel",
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    Supported,
    Unsupported(&'static str),
    Unverified,
}
impl Support {
    pub fn details(self) -> (&'static str, &'static str) {
        match self {
            Self::Supported => ("supported", ""),
            Self::Unsupported(reason) => ("unsupported", reason),
            Self::Unverified => (
                "unverified",
                "operation has not been verified for this market",
            ),
        }
    }
}

#[derive(Debug)]
pub struct UnsupportedOperation {
    pub market: String,
    pub operation: Capability,
    pub support: Support,
}
impl std::fmt::Display for UnsupportedOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (code, reason) = self.support.details();
        write!(
            f,
            "{} {} [{}] {}",
            self.market,
            self.operation.name(),
            code,
            reason
        )
    }
}
impl std::error::Error for UnsupportedOperation {}

pub struct Capabilities {
    market: String,
    entries: [Support; Capability::ALL.len()],
}
impl Capabilities {
    pub fn new(exchange: &str, config: Option<&MarketConfig>) -> Self {
        let market = match config {
            Some(c) => format!("{exchange}/{}/{}", c.trade_category, c.unified_symbol),
            None => exchange.to_owned(),
        };
        Self {
            market,
            entries: [Support::Unverified; Capability::ALL.len()],
        }
    }

    pub fn enable(mut self, operations: &[Capability]) -> Self {
        for &op in operations {
            self.entries[op as usize] = Support::Supported;
        }
        self
    }

    pub fn reject(mut self, op: Capability, reason: &'static str) -> Self {
        self.entries[op as usize] = Support::Unsupported(reason);
        self
    }

    /// Existing adapters implement this same set of spot trading operations.
    /// None is reserved for account-wide queries.
    pub fn trading(
        exchange: &str,
        config: Option<&MarketConfig>,
        categories: &[&str],
    ) -> Option<Self> {
        use Capability::*;
        let caps = Self::new(exchange, config);
        if let Some(c) = config {
            if !exchange.eq_ignore_ascii_case(&c.exchange_name)
                || !crate::common::matches_ccxt_market(c)
                || !categories.contains(&c.trade_category.as_str())
            {
                return None;
            }
        }
        let caps = caps
            .enable(&[
                Archive,
                BoardSnapshot,
                BoardStream,
                RecentTrades,
                TradeStream,
                LimitOrder,
                MarketOrder,
                CancelOrder,
                OpenOrders,
                Account,
                UserStream,
            ])
            .reject(SwapQuote, "adapter does not implement swap quotes")
            .reject(Positions, "adapter does not report derivative positions")
            .reject(Funding, "adapter does not report funding payments")
            .reject(Leverage, "adapter does not set leverage")
            .reject(ScheduleCancel, "adapter does not implement scheduled cancel");
        if config.is_some_and(|c| !crate::common::market_is_active(c)) {
            let reason = "market inactive or unverified in embedded catalog";
            return Some(caps.reject(LimitOrder, reason).reject(MarketOrder, reason));
        }
        Some(caps)
    }

    pub fn backfill(&self) -> Result<Capability, UnsupportedOperation> {
        use Capability::*;
        if self.support(TradesRange) == Support::Supported {
            return Ok(TradesRange);
        }
        self.require(Klines)?;
        Ok(Klines)
    }

    pub fn support(&self, op: Capability) -> Support {
        self.entries[op as usize]
    }
    pub fn require(&self, op: Capability) -> Result<(), UnsupportedOperation> {
        let support = self.support(op);
        if support == Support::Supported {
            return Ok(());
        }
        Err(UnsupportedOperation {
            market: self.market.clone(),
            operation: op,
            support,
        })
    }

    pub fn to_python<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let result = PyDict::new(py);
        for &op in Capability::ALL {
            let entry = PyDict::new(py);
            let support = self.support(op);
            let (code, reason) = support.details();
            entry.set_item("supported", support == Support::Supported)?;
            entry.set_item("code", code)?;
            entry.set_item("reason", reason)?;
            result.set_item(op.name(), entry)?;
        }
        Ok(result)
    }
}
