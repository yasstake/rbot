//! Bars come from a cache. It must show the same as a fresh read, also for trades that were
//! stored after it was filled. Own test binary, because it points the global data root at a
//! temporary directory.
use rbot_lib::{
    common::{get_market_config, LogStatus, MicroSec, OrderSide, Trade, DAYS, SEC, TODAY},
    db::{set_data_root, TradeDataFrame},
};
use rust_decimal::Decimal;

fn trades(start: MicroSec, count: i64) -> Vec<Trade> {
    (0..count)
        .map(|i| {
            let (time, side) = (start + SEC(600) * i + 1, if i % 3 == 0 { OrderSide::Buy } else { OrderSide::Sell });
            Trade::new(time, side, Decimal::from(100 + i % 17), Decimal::new(1 + i % 7, 1), LogStatus::UnFix, &time.to_string())
        })
        .collect()
}

#[test]
fn cached_bars_equal_a_fresh_read() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    set_data_root(root.path().to_str().unwrap());
    let config = get_market_config("hyperliquid", "BTC/USDC:USDC")?;
    let db = TradeDataFrame::get(&config, false)?;
    let mut db = db.lock().unwrap();

    // Ten archive days, then half a day that is only in the DB.
    let first = TODAY() - DAYS(11);
    let live = first + DAYS(10);
    db.insert_records(&trades(first, 144 * 10 + 72))?;
    db.archive_recorded(first + DAYS(1), live, false, false)?;

    let bars = |db: &mut TradeDataFrame, end: MicroSec, window: i64| {
        db.py_ohlcv_polars(end - SEC(window) * 30, end, window).unwrap().0
    };
    // Forward over days, back again, and into the DB, at and between the borders of minutes.
    let mut ends: Vec<MicroSec> = (4..42).map(|i| first + DAYS(1) + SEC(6 * 3600) * i).collect();
    ends.extend([first + DAYS(3), first + DAYS(9), live + SEC(7200), live + SEC(7200) + 5]);
    let mut cached = Vec::new();
    for end in &ends {
        for window in [60, 90, 3600] {
            cached.push((*end, window, bars(&mut db, *end, window)));
        }
    }
    for (end, window, bars_then) in &cached {
        db.clear_cache();
        assert!(bars(&mut db, *end, *window).equals(bars_then), "{end} {window}");
    }

    // A stored day is read once.
    let end = first + DAYS(5);
    db.clear_cache();
    let before = bars(&mut db, end, 3600);
    assert!(before.height() > 20);
    let file = db.get_archive().file_path(first + DAYS(4));
    let hidden = file.with_extension("hidden");
    std::fs::rename(&file, &hidden)?;
    assert!(bars(&mut db, end, 3600).equals(&before));
    std::fs::rename(&hidden, &file)?;

    // Trades that arrive in the DB show up at once.
    let now = live + SEC(12 * 3600);
    let height = bars(&mut db, now + SEC(3600), 3600).height();
    db.insert_records(&trades(now, 3))?;
    assert_eq!(bars(&mut db, now + SEC(3600), 3600).height(), height + 1);

    // An end at midnight reads no file of that day.
    let mut archive = db.get_archive();
    let file = archive.file_path(end);
    let hidden = file.with_extension("hidden");
    std::fs::rename(&file, &hidden)?;
    std::fs::write(&file, b"unreadable")?;
    assert_eq!(archive.fetch_cachedf(end - DAYS(1), end)?.height(), 144);
    assert!(archive.fetch_cachedf(end - DAYS(1), end + 1).is_err());
    std::fs::rename(&hidden, &file)?;

    // So does an archive day that another process added before the others, at the next look at
    // the directory. Nothing else tells this process about it.
    let early = first + DAYS(1) + SEC(3600);
    let height = bars(&mut db, early, 3600).height();
    assert_eq!(height, 1);
    let archive = db.get_archive();
    archive.write_local_day(first, &trades(first, 144), false, false)?;
    assert_eq!(bars(&mut db, early, 3600).height(), 1);
    db.expire_archive_check();
    assert_eq!(bars(&mut db, early, 3600).height(), 25);
    Ok(())
}
