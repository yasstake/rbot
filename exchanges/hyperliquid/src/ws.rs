// Copyright(c) 2026. yasstake. All rights reserved.

use futures::Stream;
use rbot_lib::common::{ExchangeConfig, MarketConfig, MultiMarketMessage};
use rbot_lib::net::{AutoConnectClient, SubscriptionAck, WebSocketClient, WsOpMessage};

use crate::message::parse_public_message;

/// The server drops a socket that sends nothing for 60 s.
const PING_INTERVAL_SEC: i64 = 30;
const SWITCH_INTERVAL_SEC: i64 = 60 * 60;
const SYNC_WAIT_RECORDS: i64 = 0;

/// Subscription requests, one JSON text each.
#[derive(Debug, Clone, Default)]
pub struct HyperliquidWsOpMessage {
    requests: Vec<String>,
}

pub(crate) fn public_subscriptions(config: &MarketConfig) -> Vec<String> {
    ["trades", "l2Book"]
        .map(|kind| {
            serde_json::json!({
                "method": "subscribe",
                "subscription": {"type": kind, "coin": config.trade_symbol},
            })
            .to_string()
        })
        .to_vec()
}

impl WsOpMessage for HyperliquidWsOpMessage {
    fn acknowledge(request: &str, reply: &str) -> anyhow::Result<SubscriptionAck> {
        let request: serde_json::Value = serde_json::from_str(request)?;
        let reply: serde_json::Value = serde_json::from_str(reply)?;
        match reply["channel"].as_str() {
            Some("subscriptionResponse") => {
                // The reply may name options that were not asked for ("nSigFigs": null).
                let accepted = &reply["data"]["subscription"];
                let asked = request["subscription"].as_object();
                anyhow::ensure!(
                    reply["data"]["method"] == "subscribe"
                        && asked.is_some_and(|asked| asked.iter().all(|(key, value)| &accepted[key] == value)),
                    "Hyperliquid acknowledged a different subscription"
                );
                Ok(SubscriptionAck::Accepted(None))
            }
            Some("pong") => Ok(SubscriptionAck::Ignore),
            Some("error") => anyhow::bail!("Hyperliquid subscription rejected: {}", reply["data"]),
            Some(_) => Ok(SubscriptionAck::Data),
            None => anyhow::bail!("Hyperliquid frame without channel"),
        }
    }

    fn new() -> Self {
        Self::default()
    }

    fn add_params(&mut self, params: &Vec<String>) {
        self.requests.extend_from_slice(params);
    }

    fn to_string(&self) -> String {
        self.requests.join("\n")
    }

    fn make_message(&self) -> Vec<String> {
        self.requests.clone()
    }

    fn get_ping_message() -> String {
        r#"{"method":"ping"}"#.to_string()
    }
}

pub struct HyperliquidPublicWsClient {
    ws: AutoConnectClient<HyperliquidWsOpMessage>,
    coin: String,
}

impl HyperliquidPublicWsClient {
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.ws.start_managed().await
    }
}

impl WebSocketClient for HyperliquidPublicWsClient {
    async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self {
        let mut ws = AutoConnectClient::new(
            server,
            config,
            &server.get_public_ws_server(),
            PING_INTERVAL_SEC,
            SWITCH_INTERVAL_SEC,
            SYNC_WAIT_RECORDS,
            None,
            None,
            false,
        );
        ws.subscribe(&public_subscriptions(config)).await;
        Self {
            ws,
            coin: config.trade_symbol.clone(),
        }
    }

    async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + Send + 'a {
        let coin = self.coin.clone();
        self.ws.events(move |text| parse_public_message(&coin, text))
    }
}

/// The same feed as the market's, for captures. Hyperliquid has no deeper one.
pub struct HyperliquidBoardFeed(HyperliquidPublicWsClient);

impl rbot_market::BoardFeed for HyperliquidBoardFeed {
    const POLICY: rbot_lib::common::DepthPolicy = rbot_lib::common::DepthPolicy::StreamSnapshot;
    const NAME: &'static str = "l2Book, up to 20 levels a side";

    async fn connect(server: &ExchangeConfig, config: &MarketConfig) -> anyhow::Result<Self> {
        let mut ws = HyperliquidPublicWsClient::new(server, config).await;
        ws.connect().await?;
        Ok(Self(ws))
    }

    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        self.0.open_stream().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbot_lib::common::get_market_config;

    #[test]
    fn subscriptions_and_acks() {
        let config = get_market_config("hyperliquid", "HYPE/USDC").unwrap();
        let mut op = HyperliquidWsOpMessage::new();
        op.add_params(&public_subscriptions(&config));
        let requests = op.make_message();
        assert_eq!(
            requests,
            [
                r#"{"method":"subscribe","subscription":{"coin":"@107","type":"trades"}}"#,
                r#"{"method":"subscribe","subscription":{"coin":"@107","type":"l2Book"}}"#,
            ]
        );

        let ack = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"trades","coin":"@107"}}}"#;
        assert!(matches!(
            HyperliquidWsOpMessage::acknowledge(&requests[0], ack).unwrap(),
            SubscriptionAck::Accepted(None)
        ));
        assert!(HyperliquidWsOpMessage::acknowledge(&requests[1], ack).is_err());
        let more = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"@107","nSigFigs":null,"mantissa":null,"fast":false}}}"#;
        assert!(matches!(
            HyperliquidWsOpMessage::acknowledge(&requests[1], more).unwrap(),
            SubscriptionAck::Accepted(None)
        ));
        assert!(HyperliquidWsOpMessage::acknowledge(&requests[0], more).is_err());
        assert!(matches!(
            HyperliquidWsOpMessage::acknowledge(&requests[0], r#"{"channel":"pong"}"#).unwrap(),
            SubscriptionAck::Ignore
        ));
        assert!(matches!(
            HyperliquidWsOpMessage::acknowledge(&requests[0], r#"{"channel":"trades","data":[]}"#).unwrap(),
            SubscriptionAck::Data
        ));
        assert!(HyperliquidWsOpMessage::acknowledge(&requests[0], r#"{"channel":"error","data":"x"}"#).is_err());
        assert_eq!(HyperliquidWsOpMessage::get_ping_message(), r#"{"method":"ping"}"#);
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn live_public_stream() {
        use futures::StreamExt;
        let server = ExchangeConfig::open("hyperliquid", true).unwrap();
        let config = get_market_config("hyperliquid", "BTC/USDC:USDC").unwrap();
        let mut client = HyperliquidPublicWsClient::new(&server, &config).await;
        client.connect().await.unwrap();
        let stream = client.open_stream().await;
        tokio::pin!(stream);
        for _ in 0..5 {
            println!("{:?}", stream.next().await.unwrap().unwrap());
        }
    }
}
