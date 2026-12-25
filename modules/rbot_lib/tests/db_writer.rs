//! The thread that writes trades to the DB. Own test binary, because it points the global data
//! root at a temporary directory.
use rbot_lib::{
    common::{get_market_config, LogStatus, OrderSide, Trade, NOW, SEC},
    db::{db_full_path, set_data_root, TradeDataFrame},
};
use rust_decimal_macros::dec;

#[tokio::test]
async fn flush_waits_for_the_writer_and_reports_its_errors() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    set_data_root(root.path().to_str().unwrap());
    let config = get_market_config("bitbank", "BTC/JPY")?;
    let start = NOW() - SEC(10_000);
    let trades = |from: i64, to: i64| -> Vec<Trade> {
        (from..to)
            .map(|i| Trade::new(start + SEC(i), OrderSide::Buy, dec![100], dec![1], LogStatus::UnFix, &i.to_string()))
            .collect()
    };
    let db = TradeDataFrame::get(&config, false)?;
    let tx = db.lock().unwrap().open_channel()?;
    for i in 0..50 {
        tx.send(trades(i * 100, (i + 1) * 100))?;
    }
    tx.flush().await?;
    let stored = db.lock().unwrap().fetch_db_df(0, 0)?;
    assert_eq!(stored.height(), 5000);

    let path = db_full_path(&config.exchange_name, &config.trade_category, &config.trade_symbol, false);
    rusqlite::Connection::open(path)?.execute("DROP TABLE trades", ())?;
    tx.send(trades(5000, 5001))?;
    let error = tx.flush().await.unwrap_err().to_string();
    assert!(error.contains("could not save trades"), "{error}");
    // Reported once.
    tx.flush().await?;
    Ok(())
}
