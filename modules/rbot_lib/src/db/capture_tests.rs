use super::*;
use crate::common::LogStatus;
use rust_decimal_macros::dec;

const START: MicroSec = 1_700_000_000 * MICRO_SECOND;

fn sec(n: i64) -> MicroSec {
    START + n * MICRO_SECOND
}

fn meta() -> CaptureMeta {
    let config = MarketConfig { exchange_name: "BYBIT".into(), ..Default::default() };
    CaptureMeta::new(&config, true, "test", "0.0.0", START)
}

fn board(id: u64, bids: &[(Decimal, Decimal)], asks: &[(Decimal, Decimal)]) -> BoardTransfer {
    let mut b = BoardTransfer::new();
    b.last_update_id = id;
    b.last_update_time = sec(id as i64) - 5;
    bids.iter().for_each(|l| b.insert_bid(l));
    asks.iter().for_each(|l| b.insert_ask(l));
    b
}

/// The book after all rows up to `until`, starting at the last full book before it.
fn replay(folder: &Path, meta: &CaptureMeta, until: MicroSec) -> [BTreeMap<Decimal, Decimal>; 2] {
    let df = parquet_to_df(&folder.join("board.parquet")).unwrap();
    let int = |name: &str| df.column(name).unwrap().i64().unwrap().iter().map(Option::unwrap).collect::<Vec<_>>();
    let (time, seq, price, size) = (int("recv_time"), int("seq"), int("price"), int("size"));
    let side: Vec<_> = df.column("side").unwrap().i32().unwrap().iter().map(Option::unwrap).collect();
    let full: Vec<_> = df.column("snapshot").unwrap().bool().unwrap().iter().map(Option::unwrap).collect();
    let rows: Vec<_> = (0..df.height()).filter(|i| time[*i] <= until).collect();
    let start = rows.iter().filter(|i| full[**i]).map(|i| seq[*i]).max().unwrap();
    let mut book: [BTreeMap<_, _>; 2] = Default::default();
    for i in rows.into_iter().filter(|i| start <= seq[*i]) {
        let price = Decimal::new(price[i], meta.scale.price);
        let size = Decimal::new(size[i], meta.scale.size);
        if size.is_zero() {
            book[side[i] as usize].remove(&price);
        } else {
            book[side[i] as usize].insert(price, size);
        }
    }
    book
}

#[test]
fn every_moment_can_be_replayed() -> Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("new").join("one");
    let mut w = CaptureWriter::create(&folder, meta())?;
    assert!(w.delta(START, &board(1, &[], &[])).is_err(), "no full book yet");
    let first = DepthRange { bid: Some(dec!(99)), ask: None };
    w.full(START, None, &board(1, &[(dec!(100), dec!(1)), (dec!(99), dec!(2))], &[(dec!(101), dec!(3))]), first)?;
    let trade = Trade::new(sec(1) - 7, OrderSide::Sell, dec!(100), dec!(0.5), LogStatus::UnFix, "t1");
    w.trades(sec(1), vec![trade])?;
    w.delta(sec(2), &board(2, &[(dec!(100), dec!(0)), (dec!(99.5), dec!(1.25))], &[]))?;
    let mut expected = vec![(sec(2), w.book.clone())];
    // A later part needs more decimal places than the first one.
    w.delta(sec(15), &board(15, &[(dec!(99.505), dec!(0.0001))], &[(dec!(102), dec!(7))]))?;
    expected.push((sec(15), w.book.clone()));
    // The exchange repeats the full book: 99 is gone, 99.5 is smaller, 102 stays.
    let second = DepthRange { bid: Some(dec!(99.5)), ask: Some(dec!(102)) };
    w.replace(sec(16), &board(16, &[(dec!(99.5), dec!(1))], &[(dec!(101), dec!(3)), (dec!(102), dec!(7))]), second)?;
    expected.push((sec(16), w.book.clone()));
    w.tick(sec(75))?;
    w.gap(sec(80), "lost")?;
    assert!(w.delta(sec(81), &board(81, &[], &[])).is_err(), "no changes inside a gap");
    let fulls = w.last_full;
    w.tick(sec(200))?;
    assert_eq!(w.last_full, fulls, "the old book is not repeated inside a gap");
    w.full(sec(201), Some(sec(200)), &board(3, &[(dec!(90), dec!(1))], &[(dec!(91), dec!(1))]), second)?;
    expected.push((sec(201), w.book.clone()));
    w.gap(sec(202), "lost again")?;

    let partial = folder.with_file_name("one.partial");
    let running: CaptureMeta = serde_json::from_slice(&std::fs::read(partial.join("meta.json"))?)?;
    assert_eq!((running.status.as_str(), running.parts.len() > 2, folder.exists()), ("recording", true, false));
    let meta = w.finish(sec(203), "interrupt")?;
    assert!(!partial.exists());
    let mut names: Vec<_> = std::fs::read_dir(&folder)?.map(|f| f.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    assert_eq!(names, ["board.parquet", "meta.json", "ranges.parquet", "trades.parquet"]);
    assert_eq!(meta, serde_json::from_slice(&std::fs::read(folder.join("meta.json"))?)?);
    assert_eq!((meta.status.as_str(), meta.stopped_by.as_deref()), ("complete", Some("interrupt")));
    assert_eq!(meta.scale, CaptureScale { price: 3, size: 4 });
    assert_eq!(meta.gaps.iter().map(|g| (g.start, g.end)).collect::<Vec<_>>(), [(sec(80), Some(sec(201))), (sec(202), None)]);
    for (time, book) in expected {
        assert_eq!(replay(&folder, &meta, time), book, "at {time}");
    }

    let board = parquet_to_df(&folder.join("board.parquet"))?;
    assert_eq!(board.height(), meta.board_rows);
    let exch: Vec<_> = board.column("exch_time")?.i64()?.iter().collect();
    assert_eq!((exch[0], exch[3]), (None, Some(sec(2) - 5)), "no exchange time for the first book");
    let trades = parquet_to_df(&folder.join("trades.parquet"))?;
    assert_eq!((trades.height(), meta.trade_rows), (1, 1));
    assert_eq!(trades.column("price")?.i64()?.get(0), Some(100_000));
    assert_eq!(trades.column("size")?.i64()?.get(0), Some(5_000));
    assert_eq!(trades.column("side")?.i32()?.get(0), Some(1));
    assert_eq!(trades.column("exch_time")?.i64()?.get(0), Some(sec(1) - 7));
    let ranges = parquet_to_df(&folder.join("ranges.parquet"))?;
    assert_eq!(ranges.column("bid_to")?.i64()?.iter().collect::<Vec<_>>(), [Some(99_000), Some(99_500)]);
    assert_eq!(ranges.column("ask_to")?.i64()?.iter().collect::<Vec<_>>(), [None, Some(102_000)]);
    Ok(())
}

#[test]
fn values_are_exact_or_refused() {
    assert_eq!(integer(dec!(0.00000001), 8).unwrap(), 1);
    assert!(integer(dec!(1.005), 2).is_err());
    assert!(integer(dec!(100000000000), 9).is_err());
    assert!(integer(dec!(1), 40).is_err());
    assert_eq!(decimals([dec!(1.500), dec!(100)].into_iter()), 1);
}

#[test]
fn a_capture_never_overwrites_another() -> Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("one");
    let w = CaptureWriter::create(&folder, meta())?;
    assert!(CaptureWriter::create(&folder, meta()).is_err(), "still recording");
    drop(w);
    std::fs::remove_dir_all(root.path().join("one.partial"))?;
    std::fs::create_dir(&folder)?;
    assert!(CaptureWriter::create(&folder, meta()).is_err(), "exists");
    Ok(())
}

#[test]
fn range_is_open_only_for_a_complete_side() {
    let mut b = board(1, &[(dec!(100), dec!(1)), (dec!(99), dec!(1))], &[(dec!(101), dec!(1)), (dec!(103), dec!(1))]);
    assert_eq!(DepthRange::of(&b), DepthRange { bid: Some(dec!(99)), ask: Some(dec!(103)) });
    b.bids_complete = true;
    assert_eq!(DepthRange::of(&b), DepthRange { bid: None, ask: Some(dec!(103)) });
    // Not part of what other processes receive.
    assert!(!BoardTransfer::from_vec(b.to_vec()).bids_complete);
}

#[test]
fn a_folder_may_end_with_a_separator() -> Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("new").join("one");
    let mut with_separator = folder.clone().into_os_string();
    with_separator.push(std::path::MAIN_SEPARATOR_STR);
    let mut w = CaptureWriter::create(Path::new(&with_separator), meta())?;
    assert!(folder.with_file_name("one.partial").exists());
    w.full(START, None, &board(1, &[(dec!(100), dec!(1))], &[(dec!(101), dec!(3))]), DepthRange { bid: None, ask: None })?;
    w.finish(sec(1), "time")?;
    assert!(folder.join("meta.json").exists());
    assert!(CaptureWriter::create(&root.path().join(".."), meta()).is_err(), "no name");
    Ok(())
}

#[test]
fn a_file_of_the_user_survives_the_end() -> Result<()> {
    // `keep_board_capture` puts one there, maybe while the capture is recorded.
    let root = tempfile::tempdir()?;
    let folder = root.path().join("one");
    let mut w = CaptureWriter::create(&folder, meta())?;
    w.full(START, None, &board(1, &[(dec!(100), dec!(1))], &[(dec!(101), dec!(3))]), DepthRange { bid: None, ask: None })?;
    std::fs::write(folder.with_file_name("one.partial").join("keep"), "")?;
    w.finish(sec(1), "time")?;
    assert!(folder.join("keep").exists());
    Ok(())
}
