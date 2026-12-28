use async_stream::stream;
use futures::{Stream, StreamExt};
use pubnub::{
    subscribe::{EventEmitter, EventSubscriber, SubscriptionParams, Update},
    Keyset, PubNubClientBuilder,
};
use serde::{Deserialize, Serialize};

use rbot_lib::{
    common::{ExchangeConfig, MarketConfig, MultiMarketMessage},
    net::{AutoConnectClient, WebSocketClient, WsOpMessage},
};

use crate::{BitbankPrivateWsMessage, BitbankPublicWsMessage, BitbankRestApi};

const PING_INTERVAL_SEC: i64 = 15;
const SWITCH_INTERVAL_SEC: i64 = 60 * 60;
const SYNC_WAIT_RECORDS: i64 = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BitbankWsOpMessage {
    rooms: Vec<String>,
}

fn public_rooms(config: &MarketConfig) -> Vec<String> {
    ["depth_diff", "depth_whole", "transactions"]
        .map(|topic| format!("{topic}_{}", config.trade_symbol))
        .to_vec()
}

impl WsOpMessage for BitbankWsOpMessage {
    fn event_room(text: &str) -> anyhow::Result<String> {
        Ok(BitbankPublicWsMessage::from_str(text)?.room_name)
    }

    /// Bitbank sends the whole book right after the join and several times a minute.
    /// Trades and depth changes can stay silent for minutes (MONA/JPY).
    fn confirms_connection(room: &str) -> bool {
        room.starts_with("depth_whole_")
    }

    fn new() -> Self {
        Self { rooms: Vec::new() }
    }

    fn add_params(&mut self, rooms: &Vec<String>) {
        self.rooms.extend_from_slice(rooms);
    }

    fn make_message(&self) -> Vec<String> {
        self.rooms
            .iter()
            .map(|room| format!("42{}", serde_json::json!(["join-room", room])))
            .collect()
    }

    fn to_string(&self) -> String {
        self.make_message().join("\n")
    }
}

pub struct BitbankPublicWsClient {
    ws: AutoConnectClient<BitbankWsOpMessage>,
    config: MarketConfig,
}

impl BitbankPublicWsClient {
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.ws.start_managed().await
    }

    pub async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self {
        let url = server.get_public_ws_server();

        log::debug!("url: {}", url);

        let mut public_ws = AutoConnectClient::new(
            server,
            config,
            &url,
            PING_INTERVAL_SEC,
            SWITCH_INTERVAL_SEC,
            SYNC_WAIT_RECORDS,
            None,
            None,
            true,
        );

        public_ws.subscribe(&public_rooms(config)).await;
        Self {
            ws: public_ws,
            config: config.clone(),
        }
    }

    pub async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a + Send {
        let rooms = public_rooms(&self.config);
        self.ws
            .events(move |text| parse_public_event(&rooms, text).map(Some))
    }
}

fn parse_public_event(rooms: &[String], text: &str) -> anyhow::Result<MultiMarketMessage> {
    let message = BitbankPublicWsMessage::from_str(text)?;
    anyhow::ensure!(
        rooms.contains(&message.room_name),
        "unexpected Bitbank room {}",
        message.room_name
    );
    Ok(message.into())
}

impl WebSocketClient for BitbankPublicWsClient {
    async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self {
        Self::new(server, config).await
    }

    async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + Send + 'a {
        self.open_stream().await
    }
}

const PUBNUB_SUB_KEY: &str = "sub-c-ecebae8e-dd60-11e6-b6b1-02ee2ddab7fe";

pub struct BitbankPrivateStreamClient {
    server: ExchangeConfig,
    incoming: Option<futures::stream::BoxStream<'static, Result<MultiMarketMessage, String>>>,
}

impl BitbankPrivateStreamClient {
    pub async fn new(server: &ExchangeConfig) -> Self {
        Self {
            server: server.clone(),
            incoming: None,
        }
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        use pubnub::subscribe::ConnectionStatus;
        let keys = BitbankRestApi::new(&self.server)
            .get_private_stream_key()
            .await?;
        anyhow::ensure!(
            !keys.pubnub_channel.is_empty() && !keys.pubnub_token.is_empty(),
            "missing PubNub subscription credentials"
        );
        let pubnub = PubNubClientBuilder::with_reqwest_transport()
            .with_keyset(Keyset {
                subscribe_key: PUBNUB_SUB_KEY,
                publish_key: None,
                secret_key: None,
            })
            .with_user_id(&keys.pubnub_channel)
            .build()
            .map_err(|_| anyhow::anyhow!("PubNub client initialization failed"))?;
        pubnub.set_token(keys.pubnub_token);
        let subscription = pubnub.subscription(SubscriptionParams {
            channels: Some(&[&keys.pubnub_channel]),
            channel_groups: None,
            options: None,
        });
        let mut status = pubnub.status_stream();
        let mut events = subscription.stream();
        subscription.subscribe();
        loop {
            match status.next().await {
                Some(ConnectionStatus::Connected | ConnectionStatus::Reconnected) => break,
                Some(ConnectionStatus::SubscriptionChanged { .. }) => continue,
                _ => anyhow::bail!("Bitbank private subscription failed"),
            }
        }
        self.incoming = Some(Box::pin(stream! {
            let _subscription = subscription;
            let _client = pubnub;
            loop {
                tokio::select! {
                    biased;
                    state = status.next() => match state {
                        Some(ConnectionStatus::Connected | ConnectionStatus::Reconnected | ConnectionStatus::SubscriptionChanged { .. }) => {}
                        _ => { yield Err("Bitbank private stream disconnected".into()); break; }
                    },
                    event = events.next() => match event {
                        Some(Update::Message(m)) => {
                            let parsed = String::from_utf8(m.data.clone()).map_err(anyhow::Error::from)
                                .and_then(Self::parse_message).and_then(Self::convert_ws_message);
                            yield parsed.map_err(|_| "invalid Bitbank private event".to_string());
                        }
                        Some(_) => {}
                        None => break,
                    }
                }
            }
        }));
        Ok(())
    }

    pub async fn open_stream(
        &mut self,
    ) -> futures::stream::BoxStream<'static, Result<MultiMarketMessage, String>> {
        if self.incoming.is_none() {
            if let Err(err) = self.connect().await {
                return futures::stream::once(async move { Err(err.to_string()) }).boxed();
            }
        }
        self.incoming.take().expect("connected PubNub subscription")
    }
}

impl BitbankPrivateStreamClient {
    fn parse_message(message: String) -> anyhow::Result<BitbankPrivateWsMessage> {
        let message: BitbankPrivateWsMessage = serde_json::from_str(&message)?;

        Ok(message)
    }

    fn convert_ws_message(message: BitbankPrivateWsMessage) -> anyhow::Result<MultiMarketMessage> {
        Ok(message.into())
    }
}

impl WebSocketClient for BitbankPrivateStreamClient {
    async fn new(server: &ExchangeConfig, _config: &MarketConfig) -> Self {
        Self::new(server).await
    }

    async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a + Send {
        self.open_stream().await
    }
}

#[cfg(test)]
mod tests {
    use rbot_lib::common::init_debug_log;

    use super::*;

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_public_ws_client() -> anyhow::Result<()> {
        init_debug_log();

        let server = ExchangeConfig::open("bitbank", true)?;
        log::debug!("server: {:?}", server);

        let config = MarketConfig::default();
        let mut client = BitbankPublicWsClient::new(&server, &config).await;
        let stream = client.open_stream().await;
        let mut stream = Box::pin(stream);

        for _i in 0..10 {
            let message = stream.next().await;
            println!("{:?}", message.unwrap());
        }
        Ok(())
    }
}
#[test]
fn capabilities_bitbank_rooms() -> anyhow::Result<()> {
    let config = ExchangeConfig::open_exchange_market("bitbank", "BTC/JPY")?;
    let rooms = public_rooms(&config);
    let mut op = BitbankWsOpMessage::new();
    op.add_params(&rooms);
    assert_eq!(
        op.make_message(),
        [
            r#"42["join-room","depth_diff_btc_jpy"]"#,
            r#"42["join-room","depth_whole_btc_jpy"]"#,
            r#"42["join-room","transactions_btc_jpy"]"#,
        ]
    );
    let event = r#"["message",{"room_name":"depth_diff_btc_jpy","message":{"data":{"a":[],"b":[["100","1"]],"t":1570080270100,"s":"123"}}}]"#;
    let MultiMarketMessage::Orderbook(board) = parse_public_event(&rooms, event)? else {
        panic!("expected order book")
    };
    assert!(!board.snapshot);
    assert_eq!(board.last_update_id, 123);
    let whole = r#"["message",{"room_name":"depth_whole_btc_jpy","message":{"data":{"bids":[["99","1"]],"asks":[["105","1"]],"asks_over":"0","bids_under":"0","asks_under":"0","bids_over":"0","ask_market":"0","bid_market":"0","timestamp":123,"sequenceId":"122"}}}]"#;
    let MultiMarketMessage::Orderbook(full) = parse_public_event(&rooms, whole)? else {
        panic!("expected full depth")
    };
    assert!(full.snapshot);
    assert_eq!(full.last_update_id, 122);
    assert!(parse_public_event(&rooms, &event.replace("btc_jpy", "xrp_jpy")).is_err());
    let event = r#"["message",{"room_name":"transactions_btc_jpy","message":{"data":{"transactions":[{"transaction_id":42,"side":"sell","price":"100","amount":"1","executed_at":1570080162855}]}}}]"#;
    let MultiMarketMessage::Trade(trades) = parse_public_event(&rooms, event)? else {
        panic!("expected trade")
    };
    assert_eq!(trades[0].id, "42");
    Ok(())
}

/// A quiet pair such as MONA/JPY: only the whole book arrives after the joins.
#[cfg(test)]
mod quiet_pair_test {
    use super::*;
    use futures::SinkExt;
    use rbot_lib::common::{DepthPolicy, OrderBook};
    use rbot_market::LiveDepth;
    use std::sync::{Arc, RwLock};
    use tokio::time::{timeout, Duration};
    use tokio_tungstenite::tungstenite::Message;

    const WHOLE: &str = r#"42["message",{"room_name":"depth_whole_mona_jpy","message":{"data":{"bids":[["99","1"]],"asks":[["105","1"]],"asks_over":"0","bids_under":"0","asks_under":"0","bids_over":"0","ask_market":"0","bid_market":"0","timestamp":123,"sequenceId":"122"}}}]"#;
    const TRADE: &str = r#"42["message",{"room_name":"transactions_mona_jpy","message":{"data":{"transactions":[{"transaction_id":ID,"side":"sell","price":"100","amount":"1","executed_at":1570080162855}]}}}]"#;

    /// Socket.IO server that sends `events` after the joins, and `later` once `go` is notified.
    async fn serve(events: Vec<String>, later: Vec<String>, go: Arc<tokio::sync::Notify>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            ws.send(Message::Text(r#"0{"sid":"a"}"#.into())).await.unwrap();
            assert_eq!(ws.next().await.unwrap().unwrap().to_text().unwrap(), "40");
            ws.send(Message::Text(r#"40{"sid":"b"}"#.into())).await.unwrap();
            let mut joins = Vec::new();
            for _ in 0..3 {
                joins.push(ws.next().await.unwrap().unwrap().to_text().unwrap().to_owned());
            }
            for event in events {
                ws.send(Message::Text(event.into())).await.unwrap();
            }
            go.notified().await;
            for event in later {
                ws.send(Message::Text(event.into())).await.unwrap();
            }
            // Keep the socket open until the client leaves.
            while let Some(Ok(_)) = ws.next().await {}
            joins
        });
        (url, task)
    }

    async fn client(url: &str) -> BitbankPublicWsClient {
        let config = ExchangeConfig::open_exchange_market("bitbank", "MONA/JPY").unwrap();
        let server = ExchangeConfig::new("BITBANK", false, "", "", url, "", "");
        BitbankPublicWsClient::new(&server, &config).await
    }

    async fn next_trade(stream: &mut (impl Stream<Item = Result<MultiMarketMessage, String>> + Unpin)) -> String {
        loop {
            let event = timeout(Duration::from_secs(5), stream.next()).await.expect("no trade arrived");
            if let MultiMarketMessage::Trade(trades) = event.unwrap().unwrap() {
                return trades[0].id.clone();
            }
        }
    }

    #[tokio::test]
    async fn connects_without_a_trade_and_receives_later_ones() {
        let go = Arc::new(tokio::sync::Notify::new());
        let (url, server) = serve(vec![WHOLE.into()], vec![TRADE.replace("ID", "42")], go.clone()).await;
        let mut ws = client(&url).await;
        timeout(Duration::from_secs(5), ws.connect()).await.expect("waited for a trade").unwrap();

        // The order book is ready too, as in `connect_market_stream`.
        let config = ExchangeConfig::open_exchange_market("bitbank", "MONA/JPY").unwrap();
        let board = Arc::new(RwLock::new(OrderBook::new(&config, 200)));
        let mut depth = LiveDepth::new(board, DepthPolicy::BufferedSnapshot);
        let init = depth.initialize(ws.open_stream().await, || async { anyhow::bail!("not used") });
        timeout(Duration::from_secs(5), init).await.expect("order book not ready").unwrap();

        go.notify_one();
        assert_eq!(next_trade(&mut Box::pin(ws.open_stream().await)).await, "42");
        drop(ws);
        let joins = timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
        assert!(joins.iter().any(|join| join.contains("transactions_mona_jpy")));
    }

    #[tokio::test]
    async fn keeps_a_trade_that_arrives_before_the_whole_book() {
        let go = Arc::new(tokio::sync::Notify::new());
        let (url, _server) = serve(vec![TRADE.replace("ID", "7"), WHOLE.into()], vec![], go).await;
        let mut ws = client(&url).await;
        timeout(Duration::from_secs(5), ws.connect()).await.unwrap().unwrap();
        assert_eq!(next_trade(&mut Box::pin(ws.open_stream().await)).await, "7");
    }

    #[tokio::test]
    async fn does_not_connect_without_the_whole_book() {
        let go = Arc::new(tokio::sync::Notify::new());
        let (url, _server) = serve(vec![TRADE.replace("ID", "7")], vec![], go).await;
        let mut ws = client(&url).await;
        assert!(timeout(Duration::from_millis(500), ws.connect()).await.is_err());
    }
}

/// The same feed as the market's, for captures. Bitbank has no deeper one.
pub struct BitbankBoardFeed(BitbankPublicWsClient);

impl rbot_market::BoardFeed for BitbankBoardFeed {
    const POLICY: rbot_lib::common::DepthPolicy = rbot_lib::common::DepthPolicy::BufferedSnapshot;
    const NAME: &'static str = "depth_whole (about 200 levels a side) and depth_diff";

    async fn connect(server: &ExchangeConfig, config: &MarketConfig) -> anyhow::Result<Self> {
        let mut ws = BitbankPublicWsClient::new(server, config).await;
        ws.connect().await?;
        Ok(Self(ws))
    }

    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        self.0.open_stream().await
    }
}

#[cfg(test)]
#[test]
fn the_whole_book_tells_which_side_is_complete() {
    let text = r#"["message",{"room_name":"depth_whole_mona_jpy","message":{"data":{"bids":[["99","1"]],"asks":[["105","1"]],"asks_over":"1002596.8537","bids_under":"0.0000","asks_under":"0","bids_over":"0","ask_market":"0","bid_market":"0","timestamp":1570080270100,"sequenceId":"124"}}}]"#;
    let Ok(MultiMarketMessage::Orderbook(book)) = parse_public_event(&["depth_whole_mona_jpy".to_string()], text) else {
        panic!("expected a book")
    };
    assert!(book.bids_complete && !book.asks_complete);
}
