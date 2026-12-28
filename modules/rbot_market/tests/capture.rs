//! A capture against a feed made up here. No network.
use rbot_lib::{
    common::{get_orderbook, BoardTransfer, DepthPolicy, ExchangeConfig, LogStatus, MarketConfig, MultiMarketMessage, OrderBook, OrderBookList, OrderSide, Trade},
    db::{parquet_to_df, CaptureMeta},
};
use rbot_market::{capture_board, BoardFeed};
use rust_decimal::{prelude::ToPrimitive, Decimal};
use rust_decimal_macros::dec;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio_stream::{Stream, StreamExt};

static CONNECTIONS: AtomicU64 = AtomicU64::new(0);

fn change(id: u64, bid: Decimal, size: Decimal) -> BoardTransfer {
    let mut b = BoardTransfer::new();
    b.first_update_id = id;
    b.last_update_id = id;
    b.last_update_time = id as i64;
    b.insert_bid(&(bid, size));
    b
}

fn full(id: u64) -> BoardTransfer {
    let mut b = change(id, dec!(100), dec!(1));
    b.insert_ask(&(dec!(105), dec!(2)));
    b.insert_ask(&(dec!(900), dec!(2)));
    b.snapshot = true;
    b.bids_complete = true;
    b
}

fn trade(id: &str) -> MultiMarketMessage {
    MultiMarketMessage::Trade(vec![Trade::new(1, OrderSide::Buy, dec!(105), dec!(0.1), LogStatus::UnFix, id)])
}

fn stream(messages: Vec<MultiMarketMessage>) -> impl Stream<Item = Result<MultiMarketMessage, String>> {
    tokio_stream::iter(messages.into_iter().map(Ok)).chain(tokio_stream::pending())
}

/// Loses update 13 on the first connection.
struct Lossy {
    connection: u64,
    opened: bool,
}

impl BoardFeed for Lossy {
    const POLICY: DepthPolicy = DepthPolicy::InclusiveRange;
    const NAME: &'static str = "lossy";
    const FULL_BOOK_HAS_TIME: bool = false;
    const PROMISED_LEVELS: usize = 1;

    async fn connect(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<Self> {
        Ok(Self { connection: CONNECTIONS.fetch_add(1, Ordering::SeqCst), opened: false })
    }

    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        use MultiMarketMessage::Orderbook;
        let first = !std::mem::replace(&mut self.opened, true);
        stream(match (self.connection, first) {
            (0, true) => vec![trade("early"), Orderbook(change(10, dec!(99), dec!(1)))],
            (0, false) => vec![
                Orderbook(change(9, dec!(98), dec!(9))), // older than the book
                Orderbook(change(11, dec!(99.5), dec!(3))),
                trade("live"),
                Orderbook(change(12, dec!(100), dec!(0))),
                Orderbook(change(14, dec!(97), dec!(9))),
            ],
            (_, true) => vec![Orderbook(change(50, dec!(101), dec!(4)))],
            (_, false) => vec![Orderbook(change(51, dec!(102), dec!(5)))],
        })
    }

    async fn full_book(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<BoardTransfer> {
        Ok(full(if CONNECTIONS.load(Ordering::SeqCst) == 1 { 10 } else { 50 }))
    }
}

struct Refused;

impl BoardFeed for Refused {
    const POLICY: DepthPolicy = DepthPolicy::StreamSnapshot;
    const NAME: &'static str = "refused";
    async fn connect(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<Self> {
        anyhow::bail!("no such market")
    }
    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        stream(vec![])
    }
}

/// Repeats the full book, like Hyperliquid and Bitbank.
struct Repeating;

impl BoardFeed for Repeating {
    const POLICY: DepthPolicy = DepthPolicy::StreamSnapshot;
    const NAME: &'static str = "repeating";
    async fn connect(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<Self> {
        Ok(Self)
    }
    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        let mut next = full(20);
        next.insert_bid(&(dec!(99), dec!(4)));
        stream(vec![MultiMarketMessage::Orderbook(next)])
    }
}

fn server() -> ExchangeConfig {
    ExchangeConfig::new("BYBIT", true, "", "", "", "", "")
}

fn config(symbol: &str) -> MarketConfig {
    MarketConfig { exchange_name: "BYBIT".into(), trade_category: "spot".into(), trade_symbol: symbol.into(), ..Default::default() }
}

/// `(seq, bids)` after every update.
fn bids(folder: &Path, meta: &CaptureMeta) -> Vec<(i64, BTreeMap<Decimal, Decimal>)> {
    let df = parquet_to_df(&folder.join("board.parquet")).unwrap();
    let int = |name: &str| df.column(name).unwrap().i64().unwrap().iter().map(Option::unwrap).collect::<Vec<_>>();
    let (seq, price, size) = (int("seq"), int("price"), int("size"));
    let side = df.column("side").unwrap().i32().unwrap();
    let snapshot = df.column("snapshot").unwrap().bool().unwrap();
    let mut states: Vec<(i64, BTreeMap<Decimal, Decimal>)> = vec![];
    for i in 0..df.height() {
        if states.last().is_none_or(|(last, _)| *last != seq[i]) {
            let old = states.last().map(|(_, book)| book.clone()).unwrap_or_default();
            states.push((seq[i], if snapshot.get(i).unwrap() { Default::default() } else { old }));
        }
        if side.get(i) == Some(0) {
            let book = &mut states.last_mut().unwrap().1;
            let price = Decimal::new(price[i], meta.scale.price);
            match Decimal::new(size[i], meta.scale.size) {
                size if size.is_zero() => { book.remove(&price); }
                size => { book.insert(price, size); }
            }
        }
    }
    states
}

#[tokio::test]
async fn a_lost_update_becomes_a_gap_and_a_new_full_book() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("a");
    let config = config("CAPTURE_LOSSY");
    // A bot in the same process reads this book.
    let bots = OrderBook::new(&config, 200);
    bots.install_depth(DepthPolicy::StreamSnapshot, &full(7), &[])?;
    // Two seconds: the second connection comes at once.
    let meta = capture_board::<Lossy>(&server(), &config, &folder, Duration::from_secs(2), "0.0.0", || false).await?;
    assert_eq!((meta.status.as_str(), meta.stopped_by.as_deref()), ("complete", Some("time")));
    assert_eq!((meta.exchange.as_str(), meta.feed.as_str(), meta.production), ("bybit", "lossy", true));
    assert_eq!(meta.gaps.len(), 1);
    assert!(meta.gaps[0].reason.contains("depth gap after 12"), "{:?}", meta.gaps);
    assert!(meta.gaps[0].end.unwrap() >= meta.gaps[0].start);
    let states: Vec<_> = bids(&folder, &meta).into_iter().map(|(_, b)| b.into_iter().collect::<Vec<_>>()).collect();
    assert_eq!(states, [
        // Update 10 is in the full book already.
        vec![(dec!(100), dec!(1))],
        vec![(dec!(99.5), dec!(3)), (dec!(100), dec!(1))],
        vec![(dec!(99.5), dec!(3))],
        vec![(dec!(100), dec!(1))],
        vec![(dec!(100), dec!(1)), (dec!(102), dec!(5))],
    ]);
    let trades = parquet_to_df(&folder.join("trades.parquet"))?;
    let ids: Vec<_> = trades.column("id")?.str()?.iter().map(Option::unwrap).collect();
    assert_eq!(ids, ["early", "live"]);
    let board = parquet_to_df(&folder.join("board.parquet"))?;
    assert!(board.column("exch_time")?.i64()?.get(0).is_none());
    let ranges = parquet_to_df(&folder.join("ranges.parquet"))?;
    assert_eq!(ranges.column("bid_to")?.i64()?.get(0), None);
    // All levels are kept, but only one is promised.
    assert_eq!(ranges.column("ask_to")?.i64()?.get(0), (dec!(105) * Decimal::from(10i64.pow(meta.scale.price))).to_i64());
    // The book of the bot is untouched.
    assert_eq!(get_orderbook(&OrderBookList::make_path(&config))?.get_last_update_id(), 7);
    Ok(())
}

#[tokio::test]
async fn a_failed_start_leaves_nothing() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("b");
    let err = capture_board::<Refused>(&server(), &config("CAPTURE_REFUSED"), &folder, Duration::from_secs(5), "0.0.0", || false).await.unwrap_err();
    assert!(format!("{err:#}").contains("no such market"), "{err:#}");
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn an_interrupt_keeps_what_was_recorded() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("c");
    let mut polls = 0;
    let stop = || {
        polls += 1;
        polls > 3
    };
    let meta = capture_board::<Repeating>(&server(), &config("CAPTURE_STOP"), &folder, Duration::from_secs(60), "0.0.0", stop).await?;
    assert_eq!(meta.stopped_by.as_deref(), Some("interrupt"));
    // Only the first book is written in full. The same book again adds no rows.
    assert_eq!(meta.board_rows, 4);
    assert!(folder.join("board.parquet").exists());
    Ok(())
}

#[tokio::test]
async fn a_writer_error_ends_the_capture() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("d");
    std::fs::create_dir(&folder)?;
    let result = capture_board::<Repeating>(&server(), &config("CAPTURE_EXISTS"), &folder, Duration::from_secs(60), "0.0.0", || false).await;
    assert!(result.unwrap_err().to_string().contains("exists"));
    Ok(())
}
