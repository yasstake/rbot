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
    let meta = capture_board::<Lossy>(&server(), &config, &folder, Duration::from_secs(2), "0.0.0", None, || false).await?;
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
    let err = capture_board::<Refused>(&server(), &config("CAPTURE_REFUSED"), &folder, Duration::from_secs(5), "0.0.0", None, || false).await.unwrap_err();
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
    let meta = capture_board::<Repeating>(&server(), &config("CAPTURE_STOP"), &folder, Duration::from_secs(60), "0.0.0", None, stop).await?;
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
    let result = capture_board::<Repeating>(&server(), &config("CAPTURE_EXISTS"), &folder, Duration::from_secs(60), "0.0.0", None, || false).await;
    assert!(result.unwrap_err().to_string().contains("exists"));
    Ok(())
}

/// Promises two levels. The best bid goes away while the full book is on its way.
struct Promising(bool);

impl BoardFeed for Promising {
    const POLICY: DepthPolicy = DepthPolicy::InclusiveRange;
    const NAME: &'static str = "promising";
    const PROMISED_LEVELS: usize = 2;
    async fn connect(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<Self> {
        Ok(Self(false))
    }
    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        let first = !std::mem::replace(&mut self.0, true);
        let changes = [change(11, dec!(100), dec!(1)), change(12, dec!(100), dec!(0))];
        stream(if first { changes.map(MultiMarketMessage::Orderbook).to_vec() } else { vec![] })
    }
    async fn full_book(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<BoardTransfer> {
        // Slow, so that the second change arrives first.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut book = full(11);
        book.bids_complete = false;
        // Not sorted: the promise is about the best prices.
        book.insert_bid(&(dec!(98), dec!(1)));
        book.insert_bid(&(dec!(99), dec!(1)));
        Ok(book)
    }
}

#[tokio::test]
async fn promised_levels_are_counted_before_later_changes() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("e");
    let meta = capture_board::<Promising>(&server(), &config("CAPTURE_PROMISE"), &folder, Duration::from_millis(300), "0.0.0", None, || false).await?;
    let price = |value: Decimal| (value * Decimal::from(10i64.pow(meta.scale.price))).to_i64();
    let ranges = parquet_to_df(&folder.join("ranges.parquet"))?;
    assert_eq!(ranges.column("bid_to")?.i64()?.get(0), price(dec!(99)), "98 was the third level");
    let saved: Vec<_> = bids(&folder, &meta)[0].1.keys().copied().collect();
    assert_eq!(saved, [dec!(98), dec!(99)], "levels beyond the promise are kept");
    Ok(())
}

/// Sends the first book, then does what `AFTER` says: 0 nothing, 1 the stream ends
/// and no connection succeeds, 2 the stream ends and the next connection hangs.
struct Quiet<const AFTER: u8>(bool);

static QUIET_CONNECTIONS: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];

impl<const AFTER: u8> BoardFeed for Quiet<AFTER> {
    const POLICY: DepthPolicy = DepthPolicy::StreamSnapshot;
    const NAME: &'static str = "quiet";
    async fn connect(_: &ExchangeConfig, _: &MarketConfig) -> anyhow::Result<Self> {
        if QUIET_CONNECTIONS[AFTER as usize].fetch_add(1, Ordering::SeqCst) > 0 {
            anyhow::ensure!(AFTER == 2, "offline");
            std::future::pending::<()>().await;
        }
        Ok(Self(false))
    }
    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        let first = !std::mem::replace(&mut self.0, true);
        if !first && AFTER > 0 {
            // Time for the test to remove the folder.
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let end = if first || AFTER == 0 { None } else { Some(Err("closed".to_string())) };
        let messages = if first { vec![MultiMarketMessage::Orderbook(full(1))] } else { vec![] };
        tokio_stream::iter(messages.into_iter().map(Ok).chain(end)).chain(tokio_stream::pending())
    }
}

async fn loses_its_folder<const AFTER: u8>(name: &str) {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join(name);
    let partial = root.path().join(format!("{name}.partial"));
    let remove = async {
        while !partial.join("meta.json").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        std::fs::remove_dir_all(&partial).unwrap();
        std::future::pending::<()>().await;
    };
    let config = config(name);
    let server = server();
    let capture = capture_board::<Quiet<AFTER>>(&server, &config, &folder, Duration::from_secs(3600), "0.0.0", None, || false);
    // The writer notices at its next write, at most 10 seconds later.
    let result = tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(14), capture) => result,
        _ = remove => unreachable!(),
    };
    let err = result.expect("the capture goes on without a writer").unwrap_err();
    assert!(format!("{err:#}").contains("No such file") || format!("{err:#}").contains("cannot find"), "{err:#}");
}

#[tokio::test]
async fn a_writer_error_ends_a_quiet_capture() {
    loses_its_folder::<0>("CAPTURE_QUIET").await;
}

#[tokio::test]
async fn a_writer_error_ends_the_wait_between_connections() {
    loses_its_folder::<1>("CAPTURE_OFFLINE").await;
}

#[tokio::test]
async fn a_writer_error_ends_a_hanging_connection() {
    loses_its_folder::<2>("CAPTURE_HANGING").await;
}
