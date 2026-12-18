use async_stream::stream;
use futures::{Stream, StreamExt};
use pubnub::{subscribe::{EventEmitter, EventSubscriber, SubscriptionParams, Update}, Keyset, PubNubClient, PubNubClientBuilder};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;


use rbot_lib::{
    common::{ExchangeConfig, MarketConfig, MultiMarketMessage, Trade, BoardTransfer, ControlMessage},
    net::{AutoConnectClient, ReceiveMessage, WsOpMessage, WebSocketClient},
};

use crate::{BitbankPrivateStreamKey, BitbankPrivateWsMessage, BitbankPublicWsMessage, BitbankRestApi };

const PING_INTERVAL_SEC: i64 = 15;
const SWITCH_INTERVAL_SEC: i64 = 60 * 60;
const SYNC_WAIT_RECORDS: i64 = 100;
const SYNC_WAIT_RECORDS_FOR_PRIVATE: i64 = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BitbankWsOpMessage {
    rooms: Vec<String>,
}

fn public_rooms(config: &MarketConfig) -> Vec<String> {
    ["depth_diff", "transactions"]
        .map(|topic| format!("{topic}_{}", config.trade_symbol))
        .to_vec()
}

impl WsOpMessage for BitbankWsOpMessage {
    fn new() -> Self {
        Self { rooms: Vec::new() }
    }

    fn add_params(&mut self, rooms: &Vec<String>) {
        self.rooms.extend_from_slice(rooms);
    }

    fn make_message(&self) -> Vec<String> {
        self.rooms.iter()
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
    _handler: Option<JoinHandle<()>>,
}

impl BitbankPublicWsClient {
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
            _handler: None,
        }
    }

    pub async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a + Send {
        let rooms = public_rooms(&self.config);
        let mut incoming = Box::pin(self.ws.open_stream().await);
        stream! {
            while let Some(message) = incoming.next().await {
                match message {
                    Ok(ReceiveMessage::Text(text)) => {
                        yield parse_public_event(&rooms, &text).map_err(|err| err.to_string());
                    }
                    Ok(_) => {}
                    Err(err) => yield Err(err),
                }
            }
        }
    }
}

fn parse_public_event(rooms: &[String], text: &str) -> anyhow::Result<MultiMarketMessage> {
    let message = BitbankPublicWsMessage::from_str(text)?;
    anyhow::ensure!(rooms.contains(&message.room_name), "unexpected Bitbank room {}", message.room_name);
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
    _system_handler: Option<JoinHandle<()>>,
}

impl BitbankPrivateStreamClient {
    pub async fn new(server: &ExchangeConfig) -> Self {
        Self {
            _system_handler: None,
        }
    }

    pub async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a + Send {
        let server = match ExchangeConfig::open("bitbank", true) {
            Ok(s) => s,
            Err(e) => return futures::stream::once(async move { Err(format!("Failed to open config: {}", e)) }).boxed(),
        };

        let keys = BitbankRestApi::new(&server)
            .get_private_stream_key()
            .await.unwrap();

        let pubnub = PubNubClientBuilder::with_reqwest_transport()
            .with_keyset(Keyset {
                subscribe_key: PUBNUB_SUB_KEY,
                publish_key: None,
                secret_key: None,
            })
            .with_user_id(&keys.pubnub_channel)
            .build().unwrap();

        pubnub.set_token(keys.pubnub_token);

        let subscription = pubnub.subscription(
            SubscriptionParams{
                channels: Some(&[&keys.pubnub_channel]),
                channel_groups: None,
                options: None,
            }
        );

        subscription.subscribe();
        
        tokio::spawn(
            pubnub
                .status_stream()
                .for_each(|status| async move { 
                    println!("\nStatus: {:?}", status) 
                }),
        );

        Box::pin(stream! {
            while let Some(message) = subscription.stream().next().await {
                match message {
                    Update::Message(message) => {
                        if let Ok(utf8_message) = String::from_utf8(message.data.clone()) {
                            println!("\nmessage: {:?}", utf8_message);
                            match Self::parse_message(utf8_message) {
                                Ok(parsed) => match Self::convert_ws_message(parsed) {
                                    Ok(converted) => yield Ok(converted),
                                    Err(e) => yield Err(format!("Failed to convert message: {}", e)),
                                },
                                Err(e) => yield Err(format!("Failed to parse message: {}", e)),
                            }
                        }
                    }
                    Update::Signal(message) => {
                    }
                    _ => {
                    }
                }
            }
        })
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
    async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self {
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
    assert_eq!(op.make_message(), [
        r#"42["join-room","depth_diff_btc_jpy"]"#,
        r#"42["join-room","transactions_btc_jpy"]"#,
    ]);
    let event = r#"["message",{"room_name":"depth_diff_btc_jpy","message":{"data":{"a":[],"b":[["100","1"]],"t":1570080270100,"s":"123"}}}]"#;
    let MultiMarketMessage::Orderbook(board) = parse_public_event(&rooms, event)? else {
        panic!("expected order book")
    };
    assert!(!board.snapshot);
    assert_eq!(board.last_update_id, 123);
    assert!(parse_public_event(&rooms, &event.replace("btc_jpy", "xrp_jpy")).is_err());
    let event = r#"["message",{"room_name":"transactions_btc_jpy","message":{"data":{"transactions":[{"transaction_id":42,"side":"sell","price":"100","amount":"1","executed_at":1570080162855}]}}}]"#;
    let MultiMarketMessage::Trade(trades) = parse_public_event(&rooms, event)? else {
        panic!("expected trade")
    };
    assert_eq!(trades[0].id, "42");
    Ok(())
}
