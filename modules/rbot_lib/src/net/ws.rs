// Copyright(c) 2022-2023. yasstake. All rights reserved.

use async_stream::stream;
use futures::stream::SplitSink;
use futures::stream::SplitStream;
use futures::SinkExt;
use futures::Stream;
use futures::StreamExt;
use strum::Display;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tokio::time::Duration;
use tokio_tungstenite::WebSocketStream;
//use tokio::task::JoinHandle;

use std::sync::Arc;

use crate::common::MarketConfig;
use crate::common::MultiMarketMessage;
use crate::common::ExchangeConfig;
//use crate::common::MultiMarketMessage;
use crate::common::{MicroSec, MICRO_SECOND, NOW};
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream};

pub trait WebSocketClient {
    async fn new(server: &ExchangeConfig, config: &MarketConfig) -> Self;
    async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<MultiMarketMessage, String>> + Send + 'a;
}

pub enum SubscriptionAck {
    Accepted(Option<u64>),
    Data,
    Ignore,
}

pub trait WsOpMessage {
    fn acknowledge(_request: &str, _reply: &str) -> anyhow::Result<SubscriptionAck> {
        anyhow::bail!("subscription validation is not implemented")
    }
    fn event_room(_text: &str) -> anyhow::Result<String> {
        anyhow::bail!("room validation is not implemented")
    }
    /// Socket.IO only: whether connecting waits for the first event of this room.
    /// Return false for rooms that can stay silent on a quiet market.
    fn confirms_connection(_room: &str) -> bool {
        true
    }

    fn new() -> Self;
    fn add_params(&mut self, params: &Vec<String>);
    fn to_string(&self) -> String;
    fn make_message(&self) -> Vec<String>;

    /// if the exhcnage requres application level ping message, return the message.
    fn get_ping_message() -> String {
        "".to_string()
    }
}

#[derive(Debug, Display, Clone, PartialEq)]
pub enum ReceiveMessage {
    Text(String),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
}

#[derive(Debug)]
pub struct SimpleWebsocket<U> {
    server: ExchangeConfig,
    config: MarketConfig,
    read_stream: Option<SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>>,
    write_sream: Option<Arc<Mutex<SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>>>>,
    url: String,
    subscribe_message: Arc<RwLock<U>>,
    init_fn: Option<fn(&ExchangeConfig) -> String>,
    url_generator: Option<fn(&ExchangeConfig, &MarketConfig) -> String>,
    ping_interval_sec: i64,
    ping_thread: Option<tokio::task::JoinHandle<()>>,
    socket_io_client: bool,
    buffered: std::collections::VecDeque<ReceiveMessage>,
    subscription_id: Option<u64>,
}

impl<U> Drop for SimpleWebsocket<U> {
    fn drop(&mut self) {
        if let Some(task) = self.ping_thread.take() { task.abort(); }
    }
}

impl<U> SimpleWebsocket<U>
where
    U: WsOpMessage,
{
    pub fn new(
        server: &ExchangeConfig,
        config: &MarketConfig,
        url: &str,
        subscribe_message: Arc<RwLock<U>>,
        ping_interval_sec: i64,
        init_fn: Option<fn(&ExchangeConfig) -> String>,
        url_generator: Option<fn(&ExchangeConfig, &MarketConfig) -> String>,
        socket_io_client: bool,
    ) -> Self {
        log::debug!("new SimpleWebsocket");
        SimpleWebsocket {
            server: server.clone(),
            config: config.clone(),
            read_stream: None,
            write_sream: None,
            url: url.to_string(),
            subscribe_message: subscribe_message.clone(),
            init_fn,       // auth message generator
            url_generator, // url generator  for reconnect(auth url, if this parameter is set url parameter is ignores)
            ping_interval_sec,
            ping_thread: None,
            buffered: Default::default(),
            subscription_id: None,
            socket_io_client,
        }
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {
        let url = match self.url_generator.as_ref() {
            Some(url_generator) => url_generator(&self.server, &self.config),
            None => self.url.clone(),
        };

        let (socket, _) = connect_async(url).await?;
        let (write_stream, read_stream) = socket.split();
        self.write_sream = Some(Arc::new(Mutex::new(write_stream)));
        self.read_stream = Some(read_stream);
        log::debug!("setup split stream");

        if let Some(auth) = self.init_fn {
            self.request_ack(auth(&self.server)).await?;
        }
        let messages = self.subscribe_message.read().await.make_message();
        if self.socket_io_client {
            let packet = self.next_text().await?;
            anyhow::ensure!(packet.starts_with("40"), "Socket.IO namespace rejected");
            let mut rooms = std::collections::HashSet::new();
            for message in messages {
                let join: serde_json::Value = serde_json::from_str(message.trim_start_matches("42"))?;
                let room = join[1].as_str().ok_or_else(|| anyhow::anyhow!("missing room"))?;
                if U::confirms_connection(room) { rooms.insert(room.to_owned()); }
                self.write_request(message).await?;
            }
            // Socket.IO provides no room acknowledgement. Keep the first events for replay.
            while !rooms.is_empty() {
                let text = self.next_text().await?;
                rooms.remove(&U::event_room(&text)?);
                self.buffer(text)?;
            }
        } else {
            for request in messages {
                if !request.is_empty() { self.request_ack(request).await?; }
            }
        }
        self.ping_thread = Some(self.spawn_ping_task());

        Ok(())
    }

    async fn write_request(&mut self, text: String) -> anyhow::Result<()> {
        let sink = self.write_sream.as_ref().ok_or_else(|| anyhow::anyhow!("socket closed"))?;
        sink.lock().await.send(Message::Text(text.into())).await?;
        Ok(())
    }

    fn buffer(&mut self, text: String) -> anyhow::Result<()> {
        anyhow::ensure!(self.buffered.len() < 4096, "subscription backlog limit");
        self.buffered.push_back(ReceiveMessage::Text(text));
        Ok(())
    }

    async fn next_text(&mut self) -> anyhow::Result<String> {
        loop {
            if let ReceiveMessage::Text(text) = self.read_frame().await.map_err(anyhow::Error::msg)? {
                return Ok(text);
            }
        }
    }

    async fn request_ack(&mut self, request: String) -> anyhow::Result<()> {
        self.write_request(request.clone()).await?;
        loop {
            let reply = self.next_text().await?;
            match U::acknowledge(&request, &reply)? {
                SubscriptionAck::Data => self.buffer(reply)?,
                SubscriptionAck::Ignore => {}
                SubscriptionAck::Accepted(id) => {
                    self.subscription_id = id;
                    return Ok(());
                }
            }
        }
    }

    pub fn spawn_ping_task(&mut self) -> tokio::task::JoinHandle<()> {
        let mut write_stream = self.write_sream.as_mut().unwrap().clone();
        let ping_interval = self.ping_interval_sec as u64;
        log::debug!("start ping: interval: {}", ping_interval);

        let handle = tokio::spawn(async move {
            // let write_stream = write_stream.clone();
            loop {
                let random = NOW() % 5_000;
                let mut sleeptime = (ping_interval as i64) * 1_000 - 5_000;
                if sleeptime < 0 {
                    sleeptime = 2_500;
                }
                tokio::time::sleep(Duration::from_millis(sleeptime as u64)).await;
                let message = Self::ping_message();
                Self::_send_message(&mut write_stream, message).await;

                tokio::time::sleep(Duration::from_millis(random as u64)).await;
                let user_ping = U::get_ping_message();
                if !user_ping.is_empty() {
                    let message = Message::Text(user_ping.into());
                    Self::_send_message(&mut write_stream, message).await;
                }
            }
        });

        handle
    }

    pub async fn send_message(&mut self, message: Message) {
        let write_stream = self.write_sream.as_mut();

        if write_stream.is_none() {
            log::error!("No write stream");
            return;
        }
        // TODO: check if connection is established.
        //        let connection = self.connection.as_mut().unwrap();
        let write_stream = write_stream.unwrap();

        Self::_send_message(write_stream, message).await;
    }

    pub async fn send_text(&mut self, message: String) {
        let message = Message::Text(message.into());
        self.send_message(message).await;
    }

    async fn _send_message(
        write_stream: &mut Arc<
            Mutex<SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>>,
        >,
        message: Message,
    ) {

        let mut write_stream = write_stream.lock().await;
        let result = write_stream.send(message).await;
        match result {
            Ok(_) => {}
            Err(e) => {
                log::error!("Error: {:?}", e.to_string());
            }
        }
        let r = write_stream.flush().await;
        match r {
            Ok(_) => {}
            Err(e) => {
                log::error!("Websocket write Error: {:?}", e.to_string());
            }
        }
    }

    pub async fn send_ping(&mut self) {
        log::debug!("*>PING*>");
        let t = NOW();
        let message = format!("{:?}", t).into_bytes();
        self.send_message(Message::Ping(message.into())).await;
    }

    pub fn ping_message() -> Message {
        let t = NOW();
        let message = format!("{:?}", t).into_bytes();
        Message::Ping(message.into())
    }

    pub async fn send_pong(&mut self, message: Vec<u8>) {
        log::debug!("*>PONG*>: {:?}", message);
        self.send_message(Message::Pong(message.into())).await;
    }

    pub async fn close(&mut self) {
        log::debug!(">>>Close connection<<<");
        if let Some(task) = self.ping_thread.take() { task.abort(); }

        self.send_message(Message::Close(None)).await;

        if let Some(write_stream) = self.write_sream.as_mut() {
            if let Err(e) = write_stream.lock().await.close().await {
                log::warn!("Error: in close stream. {:?}", e);
            }
        }

        self.write_sream = None;
    }

    pub async fn receive_text(&mut self) -> Result<ReceiveMessage, String> {
        if let Some(message) = self.buffered.pop_front() { return Ok(message); }
        self.read_frame().await
    }

    async fn read_frame(&mut self) -> Result<ReceiveMessage, String> {
        loop {
            let message = self.read_stream.as_mut().ok_or("socket closed")?.next().await;

            if message.is_none() {
                log::error!("No message");
                return Err("No message".to_string());
            }

            let message = message.unwrap();
            if message.is_err() {
                log::error!("Error: {:?}", message);
                return Err(format!("Error: {:?}", message));
            }

            let message = message.unwrap();

            match message {
                Message::Text(t) => {
                    // SOcket IO response
                    if t.starts_with("2") { // ping
                        log::warn!("message: {:?}", t);
                        self.send_text("3".to_string()).await;
                        continue;
                    }

                    if t.starts_with("0") { // connect
                        log::warn!("message: {:?}", t);
                        self.send_text("40".to_string()).await; // connect response connect
                        continue;
                    }
                    let mut t = t.to_string();
                    if t.starts_with("42") { // event message
                        t = t.trim_start_matches("42").to_string();
                    }

                    return Ok(ReceiveMessage::Text(t));
                }
                Message::Binary(b) => {
                    log::debug!("BINARY: {:?}", b);
                }
                Message::Ping(p) => {
                    log::debug!("<PING<: {:?}", p);
                    self.send_pong(p.clone().into()).await;
                    return Ok(ReceiveMessage::Ping(p.into()));
                }
                Message::Pong(p) => {
                    log::debug!("<PONG<: {:?}", p);
                    return Ok(ReceiveMessage::Pong(p.into()));
                }
                Message::Close(c) => {
                    log::debug!("CLOSE: {:?}", c);
                    self.write_sream = None;
                    self.read_stream = None;

                    return Err("Closed".to_string());
                }
                Message::Frame(message) => {
                    log::warn!("Unknown frame {:?}", message);
                }
            };
        }
    }
}

#[derive(Debug)]
pub struct AutoConnectClient<U> {
    server: ExchangeConfig,
    config: MarketConfig,
    client: Option<SimpleWebsocket<U>>,
    next_client: Option<SimpleWebsocket<U>>,
    managed: bool,
    pub url: String,
    subscribe_message: Arc<RwLock<U>>,
    last_message: String,
    last_connect_time: MicroSec,
    switch_interval: MicroSec,
    sync_records: i64, // current sync records
    sync_mode: bool,
    sync_wait_records: i64, // setting for number of records to sync
    ping_interval: MicroSec,
    init_fn: Option<fn(&ExchangeConfig) -> String>,
    url_generator: Option<fn(&ExchangeConfig, &MarketConfig) -> String>,
    socket_io_client: bool,
}

impl<U> AutoConnectClient<U>
where
    U: WsOpMessage,
{
    pub fn new(
        server: &ExchangeConfig,
        config: &MarketConfig,
        url: &str,
        ping_interval: MicroSec,
        switch_interval_sec: i64,
        sync_wait_records: i64,
        init_fn: Option<fn(&ExchangeConfig) -> String>,
        url_generator: Option<fn(&ExchangeConfig, &MarketConfig) -> String>,
        socket_io_client: bool,
    ) -> Self {
        AutoConnectClient {
            client: None,
            next_client: None,
            managed: false,
            url: url.to_string(),
            subscribe_message: Arc::new(RwLock::new(U::new())),
            last_message: "".to_string(),
            last_connect_time: 0,
            switch_interval: switch_interval_sec * MICRO_SECOND,
            sync_records: 0,
            sync_mode: false,
            sync_wait_records,
            ping_interval,
            init_fn,
            url_generator,
            server: server.clone(),
            config: config.clone(),
            socket_io_client,
        }
    }

    pub async fn start_managed(&mut self) -> anyhow::Result<()> {
        self.managed = true;
        self.connect().await
    }

    pub fn subscription_id(&self) -> Option<u64> {
        self.client.as_ref().and_then(|c| c.subscription_id)
    }

    pub async fn connect(&mut self) -> anyhow::Result<()> {

        self.client = Some(SimpleWebsocket::new(
            &self.server,
            &self.config,
            self.url.as_str(),
            self.subscribe_message.clone(),
            self.ping_interval,
            self.init_fn,
            self.url_generator,
            self.socket_io_client,
        ));
        if let Err(err) = self.client.as_mut().unwrap().connect().await {
            self.client = None;
            return Err(err);
        }
        self.last_connect_time = NOW();
        Ok(())
    }

    pub async fn connect_next(&mut self, url: Option<String>) {
        if let Some(url) = url {
            self.url = url;
        }

        self.next_client = Some(SimpleWebsocket::new(
            &self.server,
            &self.config,
            self.url.as_str(),
            self.subscribe_message.clone(),
            self.ping_interval,
            self.init_fn,
            self.url_generator,
            self.socket_io_client,
        ));
        if self.next_client.as_mut().unwrap().connect().await.is_err() {
            self.next_client = None;
        }
        self.last_connect_time = NOW();
    }

    pub async fn switch(&mut self) {
        self.client.as_mut().unwrap().close().await;
        self.client = self.next_client.take();
        self.next_client = None;

        log::info!("------WS switched-{}-----", self.url);
    }

    pub async fn send_text(&mut self, message: &str) {
        if let Some(client) = self.client.as_mut() {
            log::debug!("SEND main: {:?}", message);
            client.send_text(message.to_string()).await;
        }

        if let Some(next_client) = self.next_client.as_mut() {
            log::debug!("SEND next: {:?}", message);
            next_client.send_text(message.to_string()).await;
        }
    }

    /// Terminate the current subscription on transport or decoding failure.
    /// The owner must re-authenticate before publishing from a new socket.
    pub fn events<'a, F>(&'a mut self, decode: F) -> impl Stream<Item = Result<MultiMarketMessage, String>> + 'a
    where F: Fn(&str) -> anyhow::Result<Option<MultiMarketMessage>> + 'a {
        stream! {
            loop {
                match self.receive_text().await {
                    Ok(ReceiveMessage::Text(text)) => match decode(&text) {
                        Ok(Some(message)) => yield Ok(message),
                        Ok(None) => {}
                        Err(_) => { yield Err("invalid stream event".into()); break; }
                    },
                    Ok(_) => {}
                    Err(err) => { yield Err(err); break; }
                }
            }
        }
    }

    pub async fn open_stream<'a>(
        &'a mut self,
    ) -> impl Stream<Item = Result<ReceiveMessage, String>> + 'a {
        stream! {
            loop {
                let message = self.receive_text().await;
                yield message;
            }
        }
    }

    pub async fn receive_text(&mut self) -> Result<ReceiveMessage, String> {
        if self.managed {
            let socket = self.client.as_mut().ok_or("socket closed")?;
            return tokio::time::timeout(Duration::from_secs(65), socket.receive_text()).await
                .map_err(|_| "WebSocket heartbeat timeout".to_string())?;
        }
        let client = self.client.as_mut();
        if client.is_none() {
            log::info!("Try reconnect");
            self.connect().await.map_err(|e| e.to_string())?;
        }

        let now = NOW();

        // if connection exceed sync interval, reconnect
        if (self.last_connect_time + self.switch_interval < now) && self.next_client.is_none() {
            log::info!("create new websocket: {}", self.url);
            self.connect_next(None).await;
        }

        // if the connection_next is not None, receive message
        if self.next_client.is_some() {
            self.sync_mode = true;
        }

        // in sync mode, receive message and compare with last message.
        if self.sync_mode {
            // no sync, just switch,
            if self.sync_wait_records == 0 {
                self.switch().await;
                self.sync_mode = false;
                log::info!("SWITCH");
            }
            // in sync mode, read forward sync_wait_records.
            else if self.sync_records <= self.sync_wait_records {
                log::info!("SYNC:({})/ {}", self.url, self.sync_records);
                let message = self._receive_message().await;
                if message.is_err() {
                    log::warn!(
                        "Disconnected from server before sync start {}: {:?}",
                        self.url,
                        message
                    );
                    self.last_message = "".to_string();
                    self.sync_mode = false;
                    self.sync_records = 0;

                    return message;
                }

                let m = message.unwrap();

                if let ReceiveMessage::Text(text) = m.clone() {
                    self.last_message = text;
                }

                self.sync_records += 1;

                return Ok(m);
            } else {
                self.switch().await;

                loop {
                    let message = match self._receive_message().await {
                        Ok(message) => message,
                        Err(e) => {
                            log::warn!(
                                "Disconnected from server before sync complete {}: {:?}",
                                self.url,
                                e
                            );
                            // _receive_message has already closed the client and set it to
                            // None on error, so unwrapping it here always panicked.
                            if let Some(client) = self.client.as_mut() {
                                client.close().await;
                            }
                            self.client = None;

                            self.last_message = "".to_string();
                            self.sync_mode = false;
                            self.sync_records = 0;
                            log::warn!("few records may be lost");
                            break;
                        }
                    };

                    if let ReceiveMessage::Text(m) = message {
                        log::debug!("SYNC: {}", m);
                        if m == self.last_message {
                            log::debug!(
                                "SYNC complete: {} / {} ({})",
                                m,
                                self.last_message,
                                self.sync_records
                            );
                            self.last_message = "".to_string();
                            self.sync_mode = false;
                            self.sync_records = 0;

                            break;
                        }
                    }

                    if self.sync_records == 0 {
                        log::warn!("SYNC timeup: {}", self.last_message);
                        self.last_message = "".to_string();
                        self.sync_mode = false;
                        self.sync_records = 0;

                        break;
                    }

                    self.sync_records -= 1;
                }
            }
        }

        return self._receive_message().await;
    }

    async fn _receive_message(&mut self) -> Result<ReceiveMessage, String> {
        let mut websocket = self.client.as_mut();
        if websocket.is_none() {
            log::warn!("No websocket, try reconnect");
            self.connect().await.map_err(|e| e.to_string())?;
            websocket = self.client.as_mut();
        }

        let result = websocket.unwrap().receive_text().await;

        match result {
            Ok(_) => {
                result
            }
            Err(e) => {
                log::debug!("recive error{}, try reconnect!!", e);

                self.client.as_mut().unwrap().close().await;
                self.client = None;
                Err(e)
            }
        }
    }

    pub async fn subscribe(&mut self, message: &Vec<String>) {
        self.subscribe_message
            .as_ref()
            .write()
            .await
            .add_params(message);
    }
}

#[allow(unused_imports)]
#[cfg(test)]
mod test_exchange_ws {
    use crate::common::SecretString;
    use crate::common::{
        env_api_key, env_api_secret, init_debug_log, init_log, FeeType,
    };
    use crate::common::{MarketConfig, ExchangeConfig, NOW};
    use crate::net::{AutoConnectClient, SimpleWebsocket};
    use futures::StreamExt;
    use rust_decimal_macros::dec;
    use serde_derive::Deserialize;
    use serde_derive::Serialize;
    use std::env;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    use super::WsOpMessage;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TestServerConfig {
        pub testnet: bool,
        pub rest_server: String,
        pub public_ws: String,
        pub private_ws: String,
        pub db_base_dir: String,
        pub history_web_base: String,
        api_key: String,
        api_secret: String,
    }

    impl TestServerConfig {
        fn new() -> ExchangeConfig {
            ExchangeConfig::new(
                "BYBIT",
                false,
                "https://api-testnet.bybit.com",
                "https://api-testnet.bybit.com",
                "wss://stream-testnet.bybit.com/v5/public",
                "wss://stream-testnet.bybit.com/v5/private",
                "https://public.bybit.com",
            )
        }
    }

    fn make_market_config() -> MarketConfig {
        let server = ExchangeConfig::open("bybit", false).unwrap();
        

        server.open_market("BTC/USDT").unwrap()
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TestWsOpMessage {
        op: String,
        args: Vec<String>,
        id: i64,
    }

    #[tokio::test]
    async fn capabilities_ws_ack_buffers_early_events() -> anyhow::Result<()> {
        use futures::SinkExt;
        use super::{Message, ReceiveMessage};
        use tokio::time::{timeout, Duration};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let request = ws.next().await.unwrap().unwrap();
            assert!(request.to_text().unwrap().contains("subscribe"));
            ws.send(Message::Text("early".into())).await.unwrap();
            ws.send(Message::Text("ack".into())).await.unwrap();
            ws.close(None).await.unwrap();
        });
        let mut ws = AutoConnectClient::<TestWsOpMessage>::new(
            &TestServerConfig::new(), &MarketConfig::default(), &url, 20, 60, 0, None, None, false,
        );
        ws.subscribe(&vec!["trades".into()]).await;
        timeout(Duration::from_secs(3), ws.start_managed()).await??;
        assert_eq!(ws.subscription_id(), Some(7));
        assert_eq!(ws.receive_text().await, Ok(ReceiveMessage::Text("early".into())));
        assert!(timeout(Duration::from_secs(3), ws.receive_text()).await?.is_err());
        server.await?;
        Ok(())
    }

    impl WsOpMessage for TestWsOpMessage {
        fn acknowledge(_: &str, text: &str) -> anyhow::Result<super::SubscriptionAck> {
            match text {
                "early" => Ok(super::SubscriptionAck::Data),
                "ack" => Ok(super::SubscriptionAck::Accepted(Some(7))),
                _ => anyhow::bail!("unexpected subscription response"),
            }
        }
        fn new() -> Self {
            TestWsOpMessage {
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
            let mut messages: Vec<String> = vec![];
            for arg in &self.args {
                let m = TestWsOpMessage {
                    op: "subscribe".to_string(),
                    args: vec![arg.clone()],
                    id: NOW() % 1000,
                };
                messages.push(m.to_string());
            }

            messages
        }

        fn to_string(&self) -> String {
            serde_json::to_string(self).unwrap()
        }

        fn get_ping_message() -> String {
            r#"{"op": "ping"}"#.to_string()
        }
    }

    #[test]
    fn test_ping_message() {
        let message = SimpleWebsocket::<TestWsOpMessage>::ping_message();
        println!("PING={:?}", message);
    }

    fn url_generator(server: &ExchangeConfig, config: &MarketConfig) -> String {
        format!(
            "{}/{}",
            server.get_public_ws_server(),
            config.trade_category
        )
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn simple_connect() {
        init_log();

        let config = TestServerConfig::new();
        let mut message = TestWsOpMessage::new();

        message.add_params(&vec![
            "publicTrade.BTCUSDT".to_string(),
            "orderbook.200.BTCUSDT".to_string(),
        ]);

        let mut ws = SimpleWebsocket::new(
            &config,
            &make_market_config(),
            &config.get_public_ws_server(),
            Arc::new(RwLock::new(message)),
            10,
            None,
            Some(url_generator),
            false,
        );

        ws.connect().await.unwrap();

        let message = ws.receive_text().await;
        println!("Init: {:?}", message.unwrap());

        for _i in 0..10 {
            let message = ws.receive_text().await;
            println!("{:?}", message.unwrap());
        }
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_auto_connect_client() {
        init_log();

        let config = TestServerConfig::new();
        let mut message = TestWsOpMessage::new();

        message.add_params(&vec![
            "publicTrade.BTCUSDT".to_string(),
            "orderbook.200.BTCUSDT".to_string(),
        ]);

        let mut ws: AutoConnectClient<TestWsOpMessage> = AutoConnectClient::new(
            &config,
            &make_market_config(),
            &config.get_public_ws_server(),
            10,
            60,
            0,
            None,
            Some(url_generator),
            false,
        );

        ws.subscribe(&mut vec!["publicTrade.BTCUSDT".to_string()])
            .await;

        ws.connect().await.unwrap();

        for _i in 0..10 {
            let message = ws.receive_text().await;
            println!("{:?}", message.unwrap());
        }
    }

    #[ignore = "never finishes: streams until killed"]
    #[tokio::test]
    async fn test_auto_connect_client_stream() {
        init_log();

        let config = TestServerConfig::new();

        let mut ws: AutoConnectClient<TestWsOpMessage> = AutoConnectClient::new(
            &config,
            &make_market_config(),
            &config.get_public_ws_server(),
            10,
            60,
            0,
            None,
            Some(url_generator),
            false,
        );

        ws.subscribe(&mut vec![
            "publicTrade.BTCUSDT".to_string(),
            "orderbook.200.BTCUSDT".to_string(),
        ])
        .await;

        ws.connect().await.unwrap();

        let mut s = Box::pin(ws.open_stream().await);

        while let Some(message) = s.next().await {
            match message {
                Ok(m) => {
                    println!("{}", m);
                }
                Err(e) => {
                    println!("Error: {:?}", e);
                }
            }
        }
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_websocket_client() {
        init_log();

        let config = TestServerConfig::new();
        let mut message = TestWsOpMessage::new();

        message.add_params(&vec![
            "publicTrade.BTCUSDT".to_string(),
            "orderbook.200.BTCUSDT".to_string(),
        ]);

        let mut ws: SimpleWebsocket<TestWsOpMessage> = SimpleWebsocket::new(
            &config,
            &make_market_config(),
            &config.get_public_ws_server(),
            Arc::new(RwLock::new(message)),
            10,
            None,
            Some(url_generator),
            false,
        );

        ws.connect().await.unwrap();

        let message = ws.receive_text().await;
        println!("{}", message.unwrap());

        for _i in 0..10 {
            let message = ws.receive_text().await;
            println!("{}", message.unwrap());
        }
    }
    /*
    use crate::exchange::binance::ws::PING_INTERVAL;
    use crate::exchange::binance::BinanceConfig;
    use crate::exchange::bybit::config::BybitServerConfig;
    use crate::exchange::bybit::message::BybitWsMessage;
    */

    /*
    use super::*;
    use std::thread;
    use std::thread::sleep;
    use std::time::Duration;


    #[tokio::test]
    async fn ws_loop() {
        init_debug_log();

        let config = BinanceConfig::BTCUSDT();
        let mut message = BinanceWsOpMessage::new();

        message.add_params(&vec![
            "btcusdt@trade".to_string(),
            "btcusdt@depth".to_string(),
        ]);

        let mut ws1 = SimpleWebsocket::new(
            &config,
            "wss://stream.binance.com/ws",
            Arc::new(RwLock::new(message)),
            PING_INTERVAL,
            None,
        );

        ws1.connect().await;
        println!("connect ws1");

        let mut message2 = BinanceWsOpMessage::new();

        message2.add_params(&vec![
            "btcusdt@trade".to_string(),
            "btcusdt@depth".to_string(),
        ]);

        let mut ws2 = SimpleWebsocket::new(
            &config,
            "wss://stream.binance.com/ws",
            Arc::new(RwLock::new(message2)),
            PING_INTERVAL,
            None,
        );

        ws2.connect().await;
        println!("connect ws2");

        tokio::spawn(async move {
            for i in 0..100 {
                let message = ws1.receive_text().await;
                println!("1: {}", message.unwrap());
            }
        });

        //tokio::spawn(async move {
        for i in 0..100 {
            let message = ws2.receive_text().await;
            println!("2: {}", message.unwrap());
        }
        //});

        //sleep(Duration::from_secs(20));
    }

    #[test]
    fn test_wsmessage() {
        let message = BinanceWsOpMessage {
            method: "SUBSCRIBE".to_string(),
            params: vec!["btcusdt@trade".to_string(), "btcusdt@depth".to_string()],
            id: 1,
        };

        let message = serde_json::to_string(&message);

        if message.is_err() {
            println!("Error: {:?}", message);
            return;
        }

        let message = message.unwrap();

        println!("{}", message);
    }

    #[ignore = "requires network access to a live exchange"]
    #[tokio::test]
    async fn test_auto_connect_client() {
        init_debug_log();

        let config = BybitServerConfig::new(false);

        let mut ws: AutoConnectClient<BybitServerConfig, BybitWsOpMessage> = AutoConnectClient::new(
            &config,
            "wss://stream.bybit.com/v5/public/spot",
            PING_INTERVAL,
            60,
            0,
            None,
        );

        log::debug!("subscribe");
        ws.subscribe(&mut vec!["publicTrade.BTCUSDT".to_string()]);

        ws.connect().await;

        for _ in 0..30 {
            let message = ws.receive_text().await;

            println!("{:?}", message.unwrap());
        }
    }

    /*
        #[ignore = "requires network access to a live exchange"]
        #[tokio::test]
        async fn test_websocket_client() {
            init_debug_log();

            let config = BinanceConfig::BTCUSDT();

            let mut ws: WebSocketClient<BinanceConfig, BinanceWsOpMessage> = WebSocketClient::new(
                &config,
                "wss://stream.binance.com/ws",
                vec!["btcusdt@trade".to_string(), "btcusdt@depth".to_string()],
                PING_INTERVAL,
                None,
            );

            log::debug!("connect");
            ws._connect(|message| {
                let message: BybitWsMessage = serde_json::from_str(&message).unwrap();
                return message.into();
            })
            .await;

            let ch = ws.open_channel().await;

            for _ in 0..30 {
                let message = ch.recv();

                println!("{:?}", message.unwrap());
            }

            for _ in 0..30 {
                let message = ch.recv();

                println!("{:?}", message.unwrap());
            }

            ws.switch();

            for _ in 0..30 {
                let message = ch.recv();

                println!("{:?}", message.unwrap());
            }
        }
    */
    #[tokio::test]
    pub async fn bybit_ws_connect_test() {
        init_debug_log();
        let config = BybitServerConfig::new(false);

        let mut ws: WebSocketClient<BybitServerConfig, BybitWsOpMessage> = WebSocketClient::new(
            &config,
            "wss://stream.bybit.com/v5/public/spot",
            vec!["publicTrade.BTCUSDT".to_string()],
            PING_INTERVAL,
            60,
            0,
            None,
        );

        // ws.subscribe(&mut vec!["publicTrade.BTCUSDT".to_string()]);

        log::debug!("connect");
        ws._connect(|message| {
            let message = serde_json::from_str::<BybitWsMessage>(&message);
            if message.is_err() {
                log::error!("Error in serde_json::from_str: {:?}", message);
            }
            return message.unwrap().into();
        })
        .await;

        let ch = ws._open_channel().await;

        for _ in 0..3 {
            let message = ch.recv();

            println!("{:?}", message.unwrap());
        }
    }

    #[test]
    pub fn bybit_ws_connect_test2() {
        init_debug_log();

        let config = BybitServerConfig::new(false);

        let mut ws: WebSocketClient<BybitServerConfig, BybitWsOpMessage> = WebSocketClient::new(
            &config,
            "wss://stream.bybit.com/v5/public/linear",
            vec![
                "publicTrade.BTCUSDT".to_string(),
                "orderbook.200.BTCUSDT".to_string(),
            ],
            PING_INTERVAL,
            60,
            0,
            None,
        );

        //        log::debug!("subscribe");
        //ws.subscribe(&mut vec!["publicTrade.BTCUSDT".to_string()]);

        log::debug!("connect");
        ws.connect(|message| {
            let message: BybitWsMessage = serde_json::from_str(&message).unwrap();
            return message.into();
        });

        println!("-OPEN CHANNEL-");
        let ch = ws.open_channel();

        println!("start receive");

        for _ in 0..5 {
            let message = ch.recv();

            println!("{:?}", message.unwrap());
        }

        //        ws.subscribe(&mut vec!["orderbook.200.BTCUSDT".to_string()]);

        for _ in 0..10 {
            let message = ch.recv();

            println!("{:?}", message.unwrap());
        }
    }

    #[test]
    fn simple_websocket_connect() {
        init_debug_log();

        let config = BybitServerConfig::new(false);

        let mut ws: WebSocketClient<BybitServerConfig, BybitWsOpMessage> = WebSocketClient::new(
            &config,
            "wss://stream.bybit.com/v5/public/linear",
            vec![
                "publicTrade.BTCUSDT".to_string(),
                "orderbook.200.BTCUSDT".to_string(),
            ],
            10,
            30,
            0,
            None,
        );

        ws.connect_websocket();

        for i in 0..3000 {
            let message = ws.receive_text();

            //println!("{:?}", message.unwrap());
        }
    }
    */
}
