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
        Self::with_board(server, config, "200").await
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
    /// `depth` is the middle of the topic: a number of levels, or `full`.
    async fn with_board(server: &ExchangeConfig, config: &MarketConfig, depth: &str) -> Self {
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
                format!("orderbook.{depth}.{}", &config.trade_symbol),
            ])
            .await;

        Self { ws: public_ws }
    }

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

/// Every level of the book, for captures.
/// https://bybit-exchange.github.io/docs/v5/websocket/public/full-ob
pub struct BybitBoardFeed(BybitPublicWsClient);

const FULL_BOARD_DEPTH: usize = 10_000;

#[derive(Deserialize)]
struct BybitFullBoard {
    /// Time of the matching engine, as in the trades. Beside `data` in the stream.
    cts: Option<i64>,
    u: u64,
    b: Vec<(rust_decimal::Decimal, rust_decimal::Decimal)>,
    a: Vec<(rust_decimal::Decimal, rust_decimal::Decimal)>,
}

fn full_board(book: BybitFullBoard, time: i64) -> rbot_lib::common::BoardTransfer {
    let mut board = rbot_lib::common::BoardTransfer::new();
    board.last_update_time = rbot_lib::common::msec_to_microsec(time);
    board.first_update_id = book.u;
    board.last_update_id = book.u;
    book.b.iter().for_each(|level| board.insert_bid(level));
    book.a.iter().for_each(|level| board.insert_ask(level));
    board
}

pub(crate) fn parse_full_board(body: serde_json::Value) -> anyhow::Result<rbot_lib::common::BoardTransfer> {
    let book: BybitFullBoard = serde_json::from_value(body)?;
    let time = book.cts.ok_or_else(|| anyhow::anyhow!("full order book without a time"))?;
    let mut board = full_board(book, time);
    board.snapshot = true;
    board.bids_complete = board.bids.len() < FULL_BOARD_DEPTH;
    board.asks_complete = board.asks.len() < FULL_BOARD_DEPTH;
    Ok(board)
}

fn parse_full_event(text: &str) -> anyhow::Result<Option<MultiMarketMessage>> {
    let mut message: serde_json::Value = serde_json::from_str(text)?;
    if !message["topic"].as_str().is_some_and(|topic| topic.starts_with("orderbook.full.")) {
        return Ok(Some(serde_json::from_value::<BybitPublicWsMessage>(message)?.into()));
    }
    let time = message["cts"].as_i64().ok_or_else(|| anyhow::anyhow!("book change without a time"))?;
    let change: BybitFullBoard = serde_json::from_value(message["data"].take())?;
    // The server started over. This is not a full book: connect again and fetch one.
    anyhow::ensure!(change.u != 1, "Bybit reset the order book");
    Ok(Some(MultiMarketMessage::Orderbook(full_board(change, time))))
}

impl rbot_market::BoardFeed for BybitBoardFeed {
    const POLICY: rbot_lib::common::DepthPolicy = rbot_lib::common::DepthPolicy::InclusiveRange;
    const NAME: &'static str = "orderbook.full, full book of 10000 or more levels a side";
    /// Futures send up to 30000, but those far from the price come and go between two replies.
    const PROMISED_LEVELS: usize = FULL_BOARD_DEPTH;

    async fn connect(server: &ExchangeConfig, config: &MarketConfig) -> anyhow::Result<Self> {
        let mut ws = BybitPublicWsClient::with_board(server, config, "full").await;
        ws.connect().await?;
        Ok(Self(ws))
    }

    async fn events<'a>(&'a mut self) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a {
        self.0.ws.events(parse_full_event)
    }

    async fn full_book(server: &ExchangeConfig, config: &MarketConfig) -> anyhow::Result<rbot_lib::common::BoardTransfer> {
        crate::rest::BybitRestApi::full_board(server, config).await
    }
}

#[cfg(test)]
mod capture_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn full_board_and_its_changes() -> anyhow::Result<()> {
        let body = r#"{"s":"BTCUSDT","b":[["100","1"],["99.5","2"]],"a":[["101","3"]],"ts":1700000000005,"u":7,"seq":70,"cts":1700000000001}"#;
        let full = parse_full_board(serde_json::from_str(body)?)?;
        assert!(full.snapshot && full.bids_complete && full.asks_complete);
        assert_eq!((full.last_update_id, full.last_update_time), (7, 1_700_000_000_001_000));
        assert_eq!((full.bids.len(), full.asks[0].price), (2, dec!(101)));

        let event = |u: u64| format!(r#"{{"topic":"orderbook.full.BTCUSDT","ts":1700000000205,"type":"delta","data":{{"s":"BTCUSDT","b":[["100","0"]],"a":[],"u":{u},"seq":71}},"cts":1700000000201}}"#);
        let Some(MultiMarketMessage::Orderbook(change)) = parse_full_event(&event(8))? else { panic!("expected a book") };
        assert!(!change.snapshot);
        // A lost update must show: the range of a change is its own ID.
        assert_eq!((change.first_update_id, change.last_update_id, change.last_update_time), (8, 8, 1_700_000_000_201_000));
        assert_eq!(change.bids[0].size, dec!(0));
        assert!(parse_full_event(&event(1)).is_err(), "a reset is not a change of the book");

        let trade = r#"{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1700000000206,"data":[{"T":1700000000205,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"101","L":"PlusTick","i":"x","BT":false}]}"#;
        assert!(matches!(parse_full_event(trade)?, Some(MultiMarketMessage::Trade(t)) if t[0].price == dec!(101)));
        Ok(())
    }
}
