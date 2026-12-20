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
