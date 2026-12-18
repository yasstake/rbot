//! Offline, snapshot-only adapter. No trading, account or history methods.
use rbot_lib::{
    common::{BoardTransfer, ExchangeConfig, FeeType, MarketConfig},
    net::{Capabilities, Capability, RestApi, RestDispatch},
};

pub struct ReadOnly;

pub fn market() -> MarketConfig {
    MarketConfig::new(
        "BTC/JPY",
        "example",
        "spot",
        "btc_jpy",
        "BTC",
        "JPY",
        "JPY",
        "JPY",
        1.0,
        0.001,
        0.001,
        0.0,
        0.0,
        FeeType::Home,
    )
}

impl RestApi for ReadOnly {
    fn get_exchange(&self) -> ExchangeConfig {
        ExchangeConfig::new("example", false, "", "", "", "", "")
    }

    fn capabilities(&self, config: Option<&MarketConfig>) -> Capabilities {
        let caps = Capabilities::new("example", config);
        if config.is_some_and(|c| c == &market()) {
            caps.enable(&[Capability::BoardSnapshot])
        } else {
            caps
        }
    }

    async fn send_get_board_snapshot(
        &self,
        _: RestDispatch,
        config: &MarketConfig,
    ) -> anyhow::Result<BoardTransfer> {
        // Example response in native notation. Replace with the exchange decoder.
        let (native, bid, ask) = ("btc_jpy", ("100", "2"), ("101", "1"));
        anyhow::ensure!(native == config.trade_symbol, "unexpected instrument");
        let mut board = BoardTransfer::new();
        board.snapshot = true;
        board.insert_bid(&(bid.0.parse()?, bid.1.parse()?));
        board.insert_ask(&(ask.0.parse()?, ask.1.parse()?));
        Ok(board)
    }
}

#[tokio::main]
#[allow(dead_code)]
async fn main() -> anyhow::Result<()> {
    let config = market();
    let book = ReadOnly.get_board_snapshot(&config).await?;
    println!("{} {:?} {:?}", config.unified_symbol, book.bids, book.asks);
    Ok(())
}
