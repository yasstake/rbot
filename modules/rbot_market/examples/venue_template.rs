//! A local-only spot adapter. No registration in the live exchange catalog.
#[path = "support/spot.rs"]
mod spot;

use anyhow::Result;
use rbot_lib::{common::MarketConfig, net::RestApi};
use spot::{Adapter, Snapshot};

const VENUE: &str = "venue_template";
const SYMBOL: &str = "BTC/JPY";
const NATIVE: &str = "btc_jpy";

// Replace these fixture fields with the new venue's offline response decoder.
fn snapshot() -> Result<Snapshot> {
    Ok(Snapshot {
        symbol: NATIVE.into(),
        update_id: 42,
        timestamp_us: 1_735_689_600_000_000,
        bids: vec![("100".parse()?, "2".parse()?)],
        asks: vec![("101".parse()?, "1".parse()?)],
    })
}

fn market() -> MarketConfig {
    spot::market(VENUE, SYMBOL, NATIVE, 1.0, 0.001, 0.001)
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = market();
    let board = Adapter.get_board_snapshot(&config).await?;
    println!(
        "{} {} bid={} ask={}",
        VENUE, config.unified_symbol, board.bids[0].price, board.asks[0].price
    );
    Ok(())
}
