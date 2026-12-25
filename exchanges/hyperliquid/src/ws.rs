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
                anyhow::ensure!(
                    reply["data"]["method"] == "subscribe"
                        && reply["data"]["subscription"] == request["subscription"],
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

pub(crate) fn private_subscriptions(user: &str) -> Vec<String> {
    ["orderUpdates", "userFills"]
        .map(|kind| {
            serde_json::json!({
                "method": "subscribe",
                "subscription": {"type": kind, "user": user},
            })
            .to_string()
        })
        .to_vec()
}

/// Order updates and fills of the account in `HYPERLIQUID_API_KEY`.
/// Subscriptions are public by address, so no signature is needed.
pub struct HyperliquidPrivateWsClient {
    ws: AutoConnectClient<HyperliquidWsOpMessage>,
    state: SharedUserStreamState,
    production: bool,
}

/// Owned by one `Hyperliquid` object. A reconnect builds a new client, but
/// updates held back for their fills (and the totals so far) must survive it.
/// Never share it between streams: each socket gets every update, and the
/// first one to settle an order would hide it from the others.
pub type SharedUserStreamState = std::sync::Arc<std::sync::Mutex<crate::trading::UserStreamState>>;

impl HyperliquidPrivateWsClient {
    pub async fn new(server: &ExchangeConfig, state: SharedUserStreamState) -> Self {
        let mut ws = AutoConnectClient::new(
            server,
            &MarketConfig::default(),
            &server.get_private_ws_server(),
            PING_INTERVAL_SEC,
            SWITCH_INTERVAL_SEC,
            SYNC_WAIT_RECORDS,
            None,
            None,
            false,
        );
        let user = server.get_api_key().extract().to_ascii_lowercase();
        ws.subscribe(&private_subscriptions(&user)).await;
        Self { ws, state, production: server.is_production() }
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        // Mirrors the UserStream capability: mainnet is verified in phase 5.
        anyhow::ensure!(!self.production, "Hyperliquid mainnet user stream is unverified");
        self.ws.start_managed().await
    }

    pub async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + Send + 'a {
        let state = self.state.clone();
        self.ws.events(move |text| state.lock().unwrap().on_text(text))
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
        let private = private_subscriptions("0xabc");
        assert_eq!(private[0], r#"{"method":"subscribe","subscription":{"type":"orderUpdates","user":"0xabc"}}"#);
        let ack = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"userFills","user":"0xabc"}}}"#;
        assert!(HyperliquidWsOpMessage::acknowledge(&private[1], ack).is_ok());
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
