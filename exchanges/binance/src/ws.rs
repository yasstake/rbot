use futures::Stream;
#[cfg(test)]
use futures::StreamExt;

use rbot_lib::net::WebSocketClient;

use rbot_lib::{
    common::{ExchangeConfig, MarketConfig, MultiMarketMessage, NOW},
    net::{AutoConnectClient, WsOpMessage},
};

use crate::BinancePublicWsMessage;
use crate::BinanceUserWsMessage;
use crate::BinanceWsRawMessage;
use rbot_lib::net::SubscriptionAck;
use serde_derive::{Deserialize, Serialize};

use anyhow::anyhow;

pub const PING_INTERVAL_SEC: i64 = 20;
pub const SWITCH_INTERVAL_SEC: i64 = 60 * 60 * 12; // 12 hours
const SYNC_WAIT_RECORDS_FOR_PUBLIC: i64 = 3; // no overlap
const SYNC_WAIT_RECORDS_FOR_PRIVATE: i64 = 0; // no overlap

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BinanceWsOpMessage {
    method: String,
    params: Vec<String>,
    id: i64,
}

impl WsOpMessage for BinanceWsOpMessage {
    fn acknowledge(request: &str, reply: &str) -> anyhow::Result<SubscriptionAck> {
        let request: serde_json::Value = serde_json::from_str(request)?;
        let msg: serde_json::Value = serde_json::from_str(reply)?;
        if msg.get("e").is_some() || msg.get("event").is_some() {
            return Ok(SubscriptionAck::Data);
        }
        anyhow::ensure!(
            msg["id"] == request["id"] && msg.get("error").is_none(),
            "Binance subscription rejected or mismatched"
        );
        if request["method"] == "SUBSCRIBE" {
            anyhow::ensure!(
                msg.get("result").is_some_and(|v| v.is_null()),
                "Binance stream subscription rejected"
            );
            return Ok(SubscriptionAck::Accepted(None));
        }
        anyhow::ensure!(msg["status"] == 200, "Binance user subscription rejected");
        let id = msg["result"]["subscriptionId"]
            .as_u64()
            .ok_or_else(|| anyhow!("missing subscription ID"))?;
        Ok(SubscriptionAck::Accepted(Some(id)))
    }

    fn new() -> Self {
        BinanceWsOpMessage {
            method: "SUBSCRIBE".to_string(),
            params: vec![],
            id: NOW() % 1000,
        }
    }

    fn add_params(&mut self, params: &Vec<String>) {
        log::debug!("add_params: {:?} / {:?}", self.params, params);
        self.params.extend(params.clone());
    }

    fn make_message(&self) -> Vec<String> {
        vec![self.to_string()]
    }

    fn to_string(&self) -> String {
        if self.params.is_empty() {
            "".to_string()
        } else {
            serde_json::to_string(&self).unwrap()
        }
    }
}

pub struct BinancePublicWsClient {
    ws: AutoConnectClient<BinanceWsOpMessage>,
}

impl WebSocketClient for BinancePublicWsClient {
    async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self {
        let mut public_ws = AutoConnectClient::new(
            server,
            config,
            &server.get_public_ws_server(),
            PING_INTERVAL_SEC,
            SWITCH_INTERVAL_SEC,
            SYNC_WAIT_RECORDS_FOR_PUBLIC,
            None,
            None,
            false,
        );

        public_ws
            .subscribe(&vec![
                format!("{}@trade", config.trade_symbol.to_lowercase()),
                format!("{}@depth@100ms", config.trade_symbol.to_lowercase()),
            ])
            .await;

        Self { ws: public_ws }
    }

    async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a + Send {
        self.ws.events(|text| {
            let raw: BinanceWsRawMessage = serde_json::from_str(text)?;
            let message: BinancePublicWsMessage = raw.into();
            Ok(Some(message.into()))
        })
    }
}

impl BinancePublicWsClient {
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.ws.start_managed().await
    }
}

pub struct BinancePrivateWsClient {
    ws: AutoConnectClient<BinanceWsOpMessage>,
}

fn signed_subscription(key: &str, secret: &str, timestamp: i64) -> String {
    let payload = format!("apiKey={key}&timestamp={timestamp}");
    let signature = rbot_lib::common::hmac_sign(secret, &payload);
    serde_json::json!({
        "id": timestamp, "method": "userDataStream.subscribe.signature",
        "params": { "apiKey": key, "timestamp": timestamp, "signature": signature }
    })
    .to_string()
}

fn subscribe_user(server: &ExchangeConfig) -> String {
    signed_subscription(
        &server.get_api_key().extract(),
        &server.get_api_secret().extract(),
        NOW() / 1000,
    )
}

impl BinancePrivateWsClient {
    pub async fn new(server: &ExchangeConfig) -> Self {
        let ws = AutoConnectClient::new(
            server,
            &MarketConfig::default(),
            &server.get_private_ws_server(),
            20,
            SWITCH_INTERVAL_SEC,
            SYNC_WAIT_RECORDS_FOR_PRIVATE,
            Some(subscribe_user),
            None,
            false,
        );
        Self { ws }
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.ws.start_managed().await
    }

    fn event(text: &str, id: u64) -> anyhow::Result<Option<MultiMarketMessage>> {
        let mut envelope: serde_json::Value = serde_json::from_str(text)?;
        anyhow::ensure!(
            envelope["subscriptionId"].as_u64() == Some(id),
            "unexpected Binance subscription ID"
        );
        let event = envelope["event"].take();
        match event["e"].as_str() {
            Some("eventStreamTerminated" | "serverShutdown") => {
                anyhow::bail!("Binance subscription ended")
            }
            Some("executionReport" | "outboundAccountPosition" | "balanceUpdate") => {
                let msg: BinanceUserWsMessage = serde_json::from_value(event)?;
                Ok(Some(msg.convert_multimarketmessage("spot")))
            }
            Some(_) => Ok(None),
            None => anyhow::bail!("missing Binance event"),
        }
    }

    pub async fn open_stream(
        &mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + Send + '_ {
        let id = self.ws.subscription_id();
        self.ws.events(move |text| {
            Self::event(
                text,
                id.ok_or_else(|| anyhow!("Binance subscription not confirmed"))?,
            )
        })
    }
}

#[test]
fn capabilities_binance_subscription() {
    let request = signed_subscription("key", "secret", 123);
    let json: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(json["method"], "userDataStream.subscribe.signature");
    assert_eq!(
        json["params"]["signature"],
        rbot_lib::common::hmac_sign("secret", "apiKey=key&timestamp=123")
    );
    let ack = BinanceWsOpMessage::acknowledge(
        &request,
        r#"{"id":123,"status":200,"result":{"subscriptionId":0}}"#,
    )
    .unwrap();
    assert!(matches!(ack, SubscriptionAck::Accepted(Some(0))));
    for reply in [
        r#"{"id":123,"status":401}"#,
        r#"{"id":124,"status":200,"result":{"subscriptionId":1}}"#,
        r#"{"id":123,"status":200,"result":{}}"#,
    ] {
        assert!(BinanceWsOpMessage::acknowledge(&request, reply).is_err());
    }
    let event =
        r#"{"subscriptionId":0,"event":{"e":"outboundAccountPosition","E":1,"u":1,"B":[]}}"#;
    assert!(matches!(
        BinancePrivateWsClient::event(event, 0),
        Ok(Some(MultiMarketMessage::Account(_)))
    ));
    assert!(BinancePrivateWsClient::event(event, 1).is_err());
    assert!(BinancePrivateWsClient::event(
        r#"{"subscriptionId":0,"event":{"e":"eventStreamTerminated"}}"#,
        0
    )
    .is_err());
}

/// The largest book of `/api/v3/depth` and its changes, for captures.
pub struct BinanceBoardFeed(BinancePublicWsClient);

const CAPTURE_DEPTH: usize = 7500;

impl rbot_market::BoardFeed for BinanceBoardFeed {
    const POLICY: rbot_lib::common::DepthPolicy = rbot_lib::common::DepthPolicy::InclusiveRange;
    const NAME: &'static str = "depth@100ms, full book of up to 7500 levels a side";
    const FULL_BOOK_HAS_TIME: bool = false;

    async fn connect(server: &ExchangeConfig, config: &MarketConfig) -> anyhow::Result<Self> {
        let mut ws = BinancePublicWsClient::new(server, config).await;
        ws.connect().await?;
        Ok(Self(ws))
    }

    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        self.0.open_stream().await
    }

    async fn full_book(server: &ExchangeConfig, config: &MarketConfig) -> anyhow::Result<rbot_lib::common::BoardTransfer> {
        crate::BinanceRestApi::new(server).board(config, CAPTURE_DEPTH).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BinanceConfig;
    use crate::BinanceServerConfig;
    use rbot_lib::common::init_debug_log;

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_binance_public_ws_client() {
        let server = BinanceServerConfig::new(true);
        let config = BinanceConfig::BTCUSDT();

        let mut client = BinancePublicWsClient::new(&server, &config).await;

        // client.connect().await;

        let stream = client.open_stream().await;

        let mut stream = Box::pin(stream);

        let mut count = 0;

        while let Some(message) = stream.next().await {
            match message {
                Ok(m) => {
                    println!("Message: {:?}", m);
                }
                Err(e) => {
                    println!("Error: {:?}", e);
                }
            }

            if 100 < count {
                break;
            }
            count += 1;
        }
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_binance_private_ws_client() {
        init_debug_log();

        let server = BinanceServerConfig::new(false);
        let mut client = BinancePrivateWsClient::new(&server).await;

        client.connect().await.unwrap();

        let stream = client.open_stream().await;

        let mut stream = Box::pin(stream);

        let mut count = 0;

        while let Some(message) = stream.next().await {
            match message {
                Ok(m) => {
                    println!("Message: {:?}", m);
                }
                Err(e) => {
                    println!("Error: {:?}", e);
                }
            }

            if 100 < count {
                break;
            }
            count += 1;
        }
    }
}
