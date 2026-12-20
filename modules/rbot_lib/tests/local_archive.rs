//! Recorded trades in the DB become archive days. Own test binary, because it
//! points the global data root at a temporary directory.
use rbot_lib::{
    common::{get_market_config, LogStatus, OrderSide, Trade, DAYS, SEC, TODAY},
    db::{set_data_root, TradeDataFrame},
};
use rust_decimal_macros::dec;

#[test]
fn recorded_days_become_archive_days() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    set_data_root(root.path().to_str().unwrap());
    let config = get_market_config("hyperliquid", "BTC/USDC:USDC")?;
    let db = TradeDataFrame::get(&config, false)?;
    let mut db = db.lock().unwrap();

    let day = TODAY() - DAYS(3);
    // a full day every 10 minutes (kline-made first hour), then half of the next day
    let trades: Vec<Trade> = (0..144 + 72)
        .map(|i| {
            let status = if i < 6 { LogStatus::Virtual } else { LogStatus::UnFix };
            Trade::new(day + SEC(600) * i + 1, OrderSide::Sell, dec![100], dec![1], status, &i.to_string())
        })
        .collect();
    db.insert_records(&trades)?;

    let reports = db.archive_recorded(0, 0, false, false)?;
    let rows: Vec<(String, String, String)> = reports
        .iter()
        .map(|r| (r["status"].clone(), r["records"].clone(), r["virtual"].clone()))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("archived".into(), "144".into(), "6".into()),
            ("partial".into(), "72".into(), "0".into()),
            ("empty".into(), "0".into(), "0".into()),
        ]
    );
    assert_eq!(db.get_archive_start_time(), day);
    assert_eq!(db.get_archive_end_time(), day + DAYS(1));

    let mut archive = db.get_archive();
    let mut count = 0;
    archive.foreach(day, day + DAYS(1), &mut |_| {
        count += 1;
        Ok(())
    })?;
    assert_eq!(count, 144);

    let again = db.archive_recorded(day, day + DAYS(2), false, true)?;
    assert_eq!(again[0]["status"], "exists");
    assert_eq!(again[1]["status"], "archived");
    assert_eq!(db.get_archive_end_time(), day + DAYS(2));
    Ok(())
}
