use crate::message::{BybitPublicWsMessage, BybitUserMessage, BybitUserWsMessage};
use futures::Stream;
use rbot_lib::{
    common::{hmac_sign, AccountCoins, ExchangeConfig, MarketConfig, MultiMarketMessage, NOW},
    net::{AutoConnectClient, SubscriptionAck, WebSocketClient, WsOpMessage},
};
use serde_derive::{Deserialize, Serialize};

const PING_INTERVAL_SEC: i64 = 20;
const SWITCH_INTERVAL_SEC: i64 = 60 * 3; // 3min for test
const SYNC_WAIT_RECORDS: i64 = 0; // no overlap

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BybitWsOpMessage {
    pub op: String,
    pub args: Vec<String>,
    pub id: i64,
}

impl WsOpMessage for BybitWsOpMessage {
    fn acknowledge(request: &str, reply: &str) -> anyhow::Result<SubscriptionAck> {
        let request: serde_json::Value = serde_json::from_str(request)?;
        let msg: serde_json::Value = serde_json::from_str(reply)?;
        if msg.get("topic").is_some() {
            return Ok(SubscriptionAck::Data);
        }
        if msg["op"] == "pong" || msg["op"] == "ping" {
            return Ok(SubscriptionAck::Ignore);
        }
        anyhow::ensure!(
            msg["op"] == request["op"] && msg["success"] == true,
            "Bybit authentication or subscription rejected"
        );
        if let Some(id) = request.get("req_id") {
            anyhow::ensure!(msg.get("req_id") == Some(id), "Bybit request ID mismatch");
        }
        Ok(SubscriptionAck::Accepted(None))
    }

    fn new() -> Self {
        BybitWsOpMessage {
            op: "subscribe".to_string(),
            args: vec![],
            id: NOW() % 1000,
        }
    }

    fn add_params(&mut self, params: &Vec<String>) {
        log::debug!("add_params: {:?} / {:?}", self.args, params);
        self.args.extend(params.clone());
    }

    fn make_message(&self) -> Vec<String> {
        if self.args.is_empty() {
            return vec![];
        }
        vec![
            serde_json::json!({"op":"subscribe", "req_id":NOW().to_string(), "args":self.args})
                .to_string(),
        ]
    }

    fn get_ping_message() -> String {
        r#"{"op": "ping"}"#.to_string()
    }

    fn to_string(&self) -> String {
        serde_json::to_string(self).unwrap()
    }
}

pub struct BybitPublicWsClient {
    ws: AutoConnectClient<BybitWsOpMessage>,
}

impl WebSocketClient for BybitPublicWsClient {
    async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self {
        let mut public_ws = AutoConnectClient::new(
            server,
            config,
            &Self::public_url(server, config),
            PING_INTERVAL_SEC,
            SWITCH_INTERVAL_SEC,
            SYNC_WAIT_RECORDS,
            None,
            None,
            false,
        );

        public_ws
            .subscribe(&vec![
                format!("publicTrade.{}", &config.trade_symbol),
                format!("orderbook.200.{}", &config.trade_symbol),
            ])
            .await;

        Self { ws: public_ws }
    }

    async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a + Send {
        self.ws.events(|text| {
            let message: BybitPublicWsMessage = serde_json::from_str(text)?;
            Ok(Some(message.into()))
        })
    }
}

impl BybitPublicWsClient {
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.ws.start_managed().await
    }

    fn public_url(server: &ExchangeConfig, config: &MarketConfig) -> String {
        format!(
            "{}/{}",
            server.get_public_ws_server(),
            config.trade_category
        )
    }
}

pub struct BybitPrivateWsClient {
    ws: AutoConnectClient<BybitWsOpMessage>,
}

impl BybitPrivateWsClient {
    pub async fn new(server: &ExchangeConfig) -> Self {
        let dummy_config = MarketConfig::default();

        let mut private_ws = AutoConnectClient::new(
            server,
            &dummy_config,
            &server.get_private_ws_server(),
            PING_INTERVAL_SEC,
            SWITCH_INTERVAL_SEC,
            0,
            Some(Self::make_auth_message),
            None,
            false,
        );

        private_ws
            .subscribe(&vec!["order".to_string(), "wallet".to_string()])
            .await;

        Self { ws: private_ws }
    }

    fn make_auth_message(server: &ExchangeConfig) -> String {
        let api_key = server.get_api_key().extract();
        let secret_key = server.get_api_secret().extract();
        let time_stamp = (NOW() / 1_000) + 1_000 * 10; // 10 seconds in the future
        let sign = hmac_sign(&secret_key, &format!("GET/realtime{}", time_stamp));

        serde_json::json!({"op":"auth","args":[api_key,time_stamp,sign]}).to_string()
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.ws.start_managed().await
    }

    pub async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        self.ws.events(|text| {
            let event: BybitUserWsMessage = serde_json::from_str(text)?;
            let message = match event {
                BybitUserWsMessage::status(s) => MultiMarketMessage::Control(s.into()),
                BybitUserWsMessage::pong(_) => return Ok(None),
                BybitUserWsMessage::message(BybitUserMessage::order { data, .. }) => {
                    MultiMarketMessage::Order(data.iter().map(|o| o.into()).collect())
                }
                BybitUserWsMessage::message(BybitUserMessage::execution { .. }) => return Ok(None),
                BybitUserWsMessage::message(BybitUserMessage::wallet { data, .. }) => {
                    let mut coins = AccountCoins::new();
                    for account in data {
                        coins.append(account.into());
                    }
                    MultiMarketMessage::Account(coins)
                }
            };
            Ok(Some(message))
        })
    }
}

#[cfg(test)]
mod bybit_ws_test {
    use crate::config::BybitConfig;
    use crate::config::BybitServerConfig;
    use crate::ws::BybitPublicWsClient;
    use futures::StreamExt;
    use rbot_lib::common::init_debug_log;
    use rbot_lib::net::WebSocketClient;

    use super::BybitPrivateWsClient;

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_bybit_public_ws() {
        init_debug_log();
        let server = BybitServerConfig::new(false);
        let config = BybitConfig::BTCUSDT();

        let mut ws = BybitPublicWsClient::new(&server, &config).await;

        // ws.connect().await;

        let mut stream = Box::pin(ws.open_stream().await);

        let mut i = 0;
        while let Some(_message) = stream.next().await {
            // println!("{:?}", message);
            i += 1;
            if 1000 < i {
                break;
            }
        }
    }

    #[ignore = "requires exchange API keys and network access"]
    #[tokio::test]
    async fn test_bybit_user_ws() {
        init_debug_log();
        let server = BybitServerConfig::new(true);
        let _config = BybitConfig::BTCUSDT();

        let mut ws = BybitPrivateWsClient::new(&server).await;

        ws.connect().await.unwrap();

        let mut stream = Box::pin(ws.open_stream().await);

        let mut i = 0;
        while let Some(message) = stream.next().await {
            println!("{:?}", message);
            i += 1;
            if 10 < i {
                break;
            }
        }
    }
}
#[test]
fn capabilities_bybit_subscription() {
    let request = r#"{"op":"subscribe","req_id":"1"}"#;
    assert!(BybitWsOpMessage::acknowledge(
        request,
        r#"{"op":"subscribe","req_id":"1","success":true}"#
    )
    .is_ok());
    assert!(BybitWsOpMessage::acknowledge(
        request,
        r#"{"op":"subscribe","req_id":"2","success":true}"#
    )
    .is_err());
    assert!(
        BybitWsOpMessage::acknowledge(r#"{"op":"auth"}"#, r#"{"op":"auth","success":false}"#)
            .is_err()
    );
}
