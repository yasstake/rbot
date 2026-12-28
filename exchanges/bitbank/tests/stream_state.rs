//! What `start_proxy` tells about the stream of a real market object. Its own file, because the data
//! root holds for the whole process.
use bitbank::BitbankMarket;
use futures::{SinkExt, StreamExt};
use rbot_lib::common::{ExchangeConfig, FeedState, MARKET_HUB};
use rbot_market::MarketImpl;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;

const WHOLE: &str = r#"42["message",{"room_name":"depth_whole_mona_jpy","message":{"data":{"bids":[["99","1"]],"asks":[["105","1"]],"asks_over":"0","bids_under":"0","asks_under":"0","bids_over":"0","ask_market":"0","bid_market":"0","timestamp":123,"sequenceId":"122"}}}]"#;

/// Waits for the state of the only market.
async fn until(state: FeedState) {
    for _ in 0..500 {
        if MARKET_HUB.feeds().into_values().eq([state]) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not {state:?}: {:?}", MARKET_HUB.feeds());
}

#[tokio::test]
async fn a_market_reports_its_stream_until_it_is_gone() {
    let root = tempfile::tempdir().unwrap();
    rbot_lib::db::set_data_root(root.path().to_str().unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    // Each notification closes the connection of the moment.
    let close = std::sync::Arc::new(tokio::sync::Notify::new());
    let closed = close.clone();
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
            closed.notified().await;
        }
    });

    let server = ExchangeConfig::new("BITBANK", false, "", "", &url, "", "");
    let config = ExchangeConfig::open_exchange_market("bitbank", "MONA/JPY").unwrap();
    let mut market = BitbankMarket::async_new(&server, &config).await.unwrap();
    assert!(MARKET_HUB.feeds().is_empty());
    market.async_start_market_stream().await.unwrap();
    until(FeedState::Connected).await;
    let key = MARKET_HUB.feeds().into_keys().next().unwrap();
    assert_eq!((key.exchange, key.symbol, key.production), (config.exchange_name, config.trade_symbol, false));

    close.notify_one();
    until(FeedState::Reconnecting).await;
    until(FeedState::Connected).await;
    drop(market);
    until(FeedState::Ended).await;
}
