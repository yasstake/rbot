//! Trades that a real market object missed while its stream was reconnecting. Its own file, because
//! the data root holds for the whole process.
use bitbank::BitbankMarket;
use futures::{SinkExt, StreamExt};
use rbot_lib::common::{ExchangeConfig, LogStatus, MicroSec, Trade, FLOOR_SEC, NOW, SEC};
use rbot_lib::db::TradeDb;
use rbot_market::MarketImpl;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_tungstenite::tungstenite::Message;

const WHOLE: &str = r#"42["message",{"room_name":"depth_whole_mona_jpy","message":{"data":{"bids":[["99","1"]],"asks":[["105","1"]],"asks_over":"0","bids_under":"0","asks_under":"0","bids_over":"0","ask_market":"0","bid_market":"0","timestamp":123,"sequenceId":"122"}}}]"#;

/// One trade every 10 seconds. The time of trade `n`.
fn time(base: MicroSec, n: i64) -> MicroSec {
    base + n * SEC(10)
}

fn trades(base: MicroSec, ids: impl Iterator<Item = i64>) -> String {
    let rows: Vec<_> = ids.map(|n| {
        format!(r#"{{"transaction_id":{n},"side":"buy","price":"{}","amount":"1","executed_at":{}}}"#,
            100 + n, time(base, n) / 1000)
    }).collect();
    format!(r#"{{"transactions":[{}]}}"#, rows.join(","))
}

/// REST: only the last trades, and candles of all 60 trades.
async fn rest(base: MicroSec, oldest: i64) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut path = String::new();
            socket.read_line(&mut path).await.unwrap();
            loop {
                let mut line = String::new();
                if socket.read_line(&mut line).await.unwrap() == 0 || line.trim().is_empty() {
                    break;
                }
            }
            let data = if path.contains("/transactions") {
                trades(base, (oldest..60).rev())
            } else {
                assert!(path.contains("/candlestick/1min/"), "{path}");
                let rows: Vec<_> = (0..10).map(|m| {
                    let (first, last) = (100 + m * 6, 105 + m * 6);
                    format!(r#"["{first}","{last}","{first}","{last}","6",{}]"#, time(base, m * 6) / 1000)
                }).collect();
                format!(r#"{{"candlestick":[{{"type":"1min","ohlcv":[{}]}}]}}"#, rows.join(","))
            };
            let body = format!(r#"{{"success":1,"data":{data}}}"#);
            let reply = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.get_mut().write_all(reply.as_bytes()).await.unwrap();
        }
    });
    url
}

/// Sends trades 0 to 14, closes the connection, and sends 50 to 59 on the next one.
async fn stream(base: MicroSec) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let count = AtomicUsize::new(0);
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            ws.send(Message::Text(r#"0{"sid":"a"}"#.into())).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(r#"40{"sid":"b"}"#.into())).await.unwrap();
            for _ in 0..3 {
                ws.next().await.unwrap().unwrap();
            }
            ws.send(Message::Text(WHOLE.into())).await.unwrap();
            let first = count.fetch_add(1, Ordering::SeqCst) == 0;
            let data = trades(base, if first { 0..15 } else { 50..60 });
            let text = format!(r#"42["message",{{"room_name":"transactions_mona_jpy","message":{{"data":{data}}}}}]"#);
            ws.send(Message::Text(text.into())).await.unwrap();
            tokio::time::sleep(if first { Duration::from_millis(300) } else { Duration::from_secs(600) }).await;
        }
    });
    url
}

#[tokio::test]
async fn trades_missed_while_reconnecting_are_filled() {
    let root = tempfile::tempdir().unwrap();
    rbot_lib::db::set_data_root(root.path().to_str().unwrap());
    // The stream comes back between trades 48 and 54, so the recent trades reach that time. What
    // they do not have is in minutes that are over.
    let base = FLOOR_SEC(NOW(), 60) - SEC(480);
    let server = ExchangeConfig::new("BITBANK", false, &rest(base, 33).await, "", &stream(base).await, "", "");
    let config = ExchangeConfig::open_exchange_market("bitbank", "MONA/JPY").unwrap();
    let mut market = BitbankMarket::async_new(&server, &config).await.unwrap();
    market.async_start_market_stream().await.unwrap();

    let stored = || {
        let mut rows: Vec<Trade> = Vec::new();
        TradeDb::open(&config, false).unwrap().select(0, 0, |t| {
            rows.push(t.clone());
            Ok(())
        }).unwrap();
        rows
    };
    let is_virtual = |t: &&Trade| t.status == LogStatus::Virtual;
    for _ in 0..200 {
        if stored().iter().any(|t| is_virtual(&t)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let rows = stored();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let gaps = TradeDb::open(&config, false).unwrap().stream_gaps(0, 0).unwrap();
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    assert_eq!((gaps[0].start_time, gaps[0].filled.as_str()), (time(base, 14), "candles"));
    assert_eq!((gaps[0].candles_from, gaps[0].candles_to), (time(base, 14) + 1, time(base, 33)));
    assert_eq!(gaps[0].trades, 17);

    // Received before and after, or read again: trades 0 to 14 and 33 to 59, each once.
    let real: Vec<i64> = rows.iter().filter(|t| !is_virtual(t)).map(|t| t.id.parse().unwrap()).collect();
    assert_eq!(real, (0..15).chain(33..60).collect::<Vec<_>>());
    // Between them only candles, marked as such.
    let made: Vec<_> = rows.iter().filter(is_virtual).collect();
    assert!(made.iter().all(|t| time(base, 14) < t.time && t.time < time(base, 33)));
    for pair in rows.windows(2) {
        assert!(pair[1].time - pair[0].time <= SEC(20), "hole after {:?}", pair[0]);
    }
    // Every bar is the bar of the exchange: nothing is missing and nothing is counted twice.
    for minute in 0..10 {
        let bar: Vec<_> = rows.iter().filter(|t| FLOOR_SEC(t.time, 60) == time(base, minute * 6)).collect();
        let prices: Vec<f64> = bar.iter().map(|t| t.price.to_string().parse().unwrap()).collect();
        let volume: f64 = bar.iter().map(|t| t.size.to_string().parse::<f64>().unwrap()).sum();
        let first = (100 + minute * 6) as f64;
        assert_eq!((prices[0], prices[prices.len() - 1]), (first, first + 5.0), "minute {minute}");
        assert_eq!(prices.iter().cloned().fold(0.0, f64::max), first + 5.0);
        assert_eq!(prices.iter().cloned().fold(f64::MAX, f64::min), first);
        assert!((volume - 6.0).abs() < 1e-9, "minute {minute}: {volume}");
    }
}
