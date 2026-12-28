use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::Stream;

use crossbeam_channel::Receiver;
use socket2::{Domain, Socket, Type};
use socket2::{Protocol, SockAddr};

use pyo3::pyclass;
// use pyo3::pymethods;
use serde_derive::Deserialize;
use serde_derive::Serialize;

use async_stream::stream;

use crate::common::{env_rbot_multicast_addr, env_rbot_multicast_port, ControlMessage, FeedKey, FeedState, MarketMessage};

#[pyclass(from_py_object)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BroadcastMessage {
    pub exchange: String,
    pub category: String,
    pub symbol: String,
    /// Main net or test net. Both use the same names. None: the sender did not say.
    #[serde(default)]
    pub production: Option<bool>,
    /// The `start_proxy` that relayed this, 0 inside one process.
    #[serde(default)]
    pub source: u64,
    pub msg: MarketMessage,
}

impl BroadcastMessage {
    /// What `start_proxy` sends every second, for all markets. `running` is false in its last message.
    pub fn beat(source: u64, running: bool) -> Self {
        Self {
            exchange: String::new(),
            category: String::new(),
            symbol: String::new(),
            production: None,
            source,
            msg: MarketMessage::Control(ControlMessage {
                status: running,
                operation: "start_proxy".into(),
                message: String::new(),
            }),
        }
    }

    /// What `start_proxy` sends every second for each of its markets.
    pub fn feed_beat(source: u64, key: FeedKey, state: FeedState) -> Self {
        Self {
            exchange: key.exchange,
            category: key.category,
            symbol: key.symbol,
            production: Some(key.production),
            source,
            msg: MarketMessage::Control(ControlMessage {
                status: state != FeedState::Ended,
                operation: "start_proxy".into(),
                message: serde_json::to_string(&state).unwrap(),
            }),
        }
    }

    fn feed_state(&self) -> Option<FeedState> {
        match &self.msg {
            MarketMessage::Control(control) => serde_json::from_str(&control.message).ok(),
            _ => None,
        }
    }

    pub fn is_beat(&self) -> bool {
        self.exchange.is_empty() && matches!(self.msg, MarketMessage::Control(_))
    }

    pub fn filter(&self, exchange: &str, category: &str, symbol: &str) -> bool {
        (self.exchange == exchange || exchange.is_empty())
            && (self.category == category || category.is_empty())
            && (self.symbol == symbol || symbol.is_empty())
    }
}

impl From<BroadcastMessage> for MarketMessage {
    fn from(val: BroadcastMessage) -> Self {
        val.msg
    }
}

/// When something was last heard of.
#[derive(Debug, Default)]
pub struct Signs {
    silent: AtomicU64,
    seen: AtomicBool,
}

impl Signs {
    /// Seconds since the last sign.
    pub fn silent(&self) -> u64 {
        self.silent.load(SeqCst)
    }

    pub fn seen(&self) -> bool {
        self.seen.load(SeqCst)
    }

    fn sign(&self) {
        // Before `seen`: the wait for the first sign can have been long.
        self.silent.store(0, SeqCst);
        self.seen.store(true, SeqCst);
    }
}

/// Whether `start_proxy` is there and gets data of the market, as the receiving thread sees it. The
/// reader of the queue can be far behind, so a message in the queue is no sign of life.
#[derive(Debug, Default)]
pub struct ProxyStatus {
    pub proxy: Signs,
    /// Of a stream that is connected or reconnects.
    pub market: Signs,
    ended: AtomicBool,
    feed: Mutex<FeedState>,
}

impl ProxyStatus {
    /// The proxy said that it ends, and no other one came.
    pub fn ended(&self) -> bool {
        self.ended.load(SeqCst)
    }

    /// What the proxy said last about the stream of the market.
    pub fn feed(&self) -> FeedState {
        *self.feed.lock().unwrap()
    }

    pub fn sign_proxy(&self, running: bool) {
        self.ended.store(!running, SeqCst);
        self.proxy.sign();
    }

    pub fn sign_market(&self, state: FeedState) {
        *self.feed.lock().unwrap() = state;
        // An ended stream is no sign of life. But a run that begins with one must not wait forever.
        if state != FeedState::Ended || !self.market.seen() {
            self.market.sign();
        }
    }

    pub fn add_silent_second(&self) {
        for signs in [&self.proxy, &self.market] {
            signs.silent.fetch_add(1, SeqCst);
        }
    }
}

/// The message with its `source`.
impl From<BroadcastMessage> for (u64, MarketMessage) {
    fn from(val: BroadcastMessage) -> Self {
        (val.source, val.msg)
    }
}

/// A message that never left this process.
impl From<MarketMessage> for (u64, MarketMessage) {
    fn from(val: MarketMessage) -> Self {
        (0, val)
    }
}

/// For messages to the user.
pub fn environment(production: Option<bool>) -> &'static str {
    match production {
        Some(true) => "the main net (production=True)",
        Some(false) => "the test net (production=False)",
        None => "an unknown environment (is it another version of rbot?)",
    }
}

/// Sends market data to every process on this machine. Never leaves the loopback interface.
#[derive(Debug)]
pub struct UdpSender {
    socket: Socket,
    multicast_addr: SockAddr,
}

impl UdpSender {
    pub fn open() -> Self {
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).unwrap();

        // Windowsの場合
        #[cfg(target_os = "windows")]
        {
            socket.set_reuse_address(true).unwrap();
            // socket.set_exclusive_address_use(false).unwrap();
        }

        // Windows以外の場合
        #[cfg(not(target_os = "windows"))]
        {
            socket.set_reuse_address(true).unwrap();
            // SO_REUSEPORTはLinuxとmacOSで利用可能ですが、Windowsでは利用できません。
            // そのため、このオプションを設定するコードはWindows以外でのみコンパイルされます。
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            socket.set_reuse_port(true).unwrap();
        }

        // Without an interface the OS picks a LAN one, which leaks the data and fails
        // when the network is down or macOS denies local network access.
        socket.bind(&SockAddr::from(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))).unwrap();
        socket.set_multicast_if_v4(&Ipv4Addr::LOCALHOST).unwrap();
        socket.set_multicast_loop_v4(true).unwrap();
        socket.set_multicast_ttl_v4(0).unwrap();

        let multicast_addr = format!(
            "{}:{}",
            env_rbot_multicast_addr(),
            env_rbot_multicast_port()
        );

        let multicast_addr: SocketAddr = multicast_addr.parse().unwrap();

        Self {
            socket,
            multicast_addr: multicast_addr.into(),
        }
    }

    pub fn send(&self, message: &str) -> Result<usize, std::io::Error> {
        log::debug!("UDP send: [{:?}], {}", self.multicast_addr, message);
        self.socket
            .send_to(message.as_bytes(), &self.multicast_addr)
    }

    pub fn send_market_message(
        &self,
        exchange_name: &str,
        category: &str,
        symbol: &str,
        message: &MarketMessage,
    ) -> anyhow::Result<usize> {
        let exchange = exchange_name.to_string();
        let category = category.to_string();
        let symbol = symbol.to_string();

        let message = BroadcastMessage {
            exchange,
            category,
            symbol,
            production: None,
            source: 0,
            msg: message.clone(),
        };

        self.send_message(&message)
    }

    pub fn send_message(&self, message: &BroadcastMessage) -> anyhow::Result<usize> {
        let msg = serde_json::to_string(message).unwrap();
        let size = self.socket.send_to(msg.as_bytes(), &self.multicast_addr)?;

        Ok(size)
    }
}

const UDP_SIZE: usize = 4096;

#[derive(Debug)]
pub struct UdpReceiver {
    // Received through std's UdpSocket so the buffer is plain initialized bytes
    // (socket2's recv_from needs MaybeUninit and an unsafe cast to read it).
    socket: std::net::UdpSocket,
    buf: [u8; UDP_SIZE],
}

impl UdpReceiver {
    // TODO: remove aget_id from param
    pub fn open() -> Self {
        let multicast_addr = Ipv4Addr::from_str(&env_rbot_multicast_addr());
        if multicast_addr.is_err() {
            log::error!("multicast_addr error {:?}", multicast_addr);
        }
        let multicast_addr = multicast_addr.unwrap();
        let multicast_port = env_rbot_multicast_port();

        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).unwrap();

        // Windowsの場合
        #[cfg(target_os = "windows")]
        {
            socket.set_reuse_address(true).unwrap();
            // socket.set_exclusive_address_use(false).unwrap();
        }

        // Windows以外の場合
        #[cfg(not(target_os = "windows"))]
        {
            socket.set_reuse_address(true).unwrap();
            // SO_REUSEPORTはLinuxとmacOSで利用可能ですが、Windowsでは利用できません。
            // そのため、このオプションを設定するコードはWindows以外でのみコンパイルされます。
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            socket.set_reuse_port(true).unwrap();
        }

        #[cfg(not(target_os = "windows"))]
        socket.set_reuse_port(true).unwrap();

        let addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, multicast_port as u16);
        let addr = SockAddr::from(addr);
        let r = socket.bind(&addr);
        if r.is_err() {
            log::error!("bind error");
        }

        let r = socket.join_multicast_v4(&multicast_addr, &Ipv4Addr::LOCALHOST);
        if r.is_err() {
            log::error!("join_multicast_v4 error");
        }

        let socket: std::net::UdpSocket = socket.into();
        let buf = [0u8; UDP_SIZE];

        Self {
            socket,
            buf,
        }
    }

    pub fn receive(&mut self) -> Result<String, std::io::Error> {
        // The port is open on all interfaces, so drop anything another machine sends.
        let amt = loop {
            let (amt, addr) = self.socket.recv_from(&mut self.buf)?;
            if addr.ip().is_loopback() {
                break amt;
            }
            log::warn!("skip UDP message from another host: {}", addr);
        };

        let msg = std::str::from_utf8(&self.buf[..amt])
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(msg.to_string())
    }

    pub fn receive_message(&mut self) -> Result<BroadcastMessage, std::io::Error> {
        let msg = self.receive()?;
        // Any JSON error (including EOF on a truncated packet) is bad data, not a socket error.
        let msg = serde_json::from_str::<BroadcastMessage>(&msg)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(msg)
    }

    pub async fn async_receive(&mut self) -> Result<String, std::io::Error> {
        self.receive()
    }

    pub async fn async_receive_message(&mut self) -> Result<BroadcastMessage, std::io::Error> {
        let msg = self.async_receive().await?;
        // Any JSON error (including EOF on a truncated packet) is bad data, not a socket error.
        let msg = serde_json::from_str::<BroadcastMessage>(&msg)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(msg)
    }

    pub async fn receive_stream<'a>(
        &'a mut self,
        exchange: &'a str,
        category: &'a str,
        symbol: &'a str,
        agent_id: &'a str,
    ) -> impl Stream<Item = anyhow::Result<MarketMessage>> + 'a {
        stream! {
            loop {
                let msg = match self.async_receive_message().await {
                    Ok(msg) => msg,
                    // A malformed packet from the multicast group must not end the stream.
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                        log::warn!("skip invalid UDP message: {}", e);
                        continue;
                    }
                    Err(e) => Err(e)?,
                };

                if msg.filter(exchange, category, symbol) {
                    match msg.msg {
                        MarketMessage::Order(ref order) => {
                            if order.is_my_order(agent_id) {
                                yield Ok(msg.msg);
                            }
                        }
                        _ => {
                            yield Ok(msg.msg);
                        }
                    }
                }
            }
        }
    }

    pub fn receive_market_message(&mut self) -> Result<MarketMessage, std::io::Error> {
        let msg = self.receive_message()?;

        let market_message: MarketMessage = msg.into();
        Ok(market_message)
    }

    /// Messages of one market in one environment. A message of the other environment ends the
    /// channel with an `ErrorMessage`, because it would go on as if it were the same market.
    /// The status follows the proxy and its stream of the market. Beats do not go to the queue.
    /// The thread ends when the status is dropped.
    /// The queue keeps the `source` of every message, because the reader can be far behind.
    pub fn open_channel(
        exchange: &str,
        category: &str,
        symbol: &str,
        agent_id: &str,
        production: bool,
    ) -> anyhow::Result<(Receiver<BroadcastMessage>, Arc<ProxyStatus>)> {
        let exchange = exchange.to_string();
        let category = category.to_string();
        let symbol = symbol.to_string();
        let agent_id = agent_id.to_string();

        let mut udp = Self::open();
        let (tx, rx) = crossbeam_channel::unbounded::<BroadcastMessage>();

        let status = Arc::new(ProxyStatus::default());
        let shared = status.clone();

        // TOD: change to async
        std::thread::spawn(move || {
            const SECOND: Duration = Duration::from_secs(1);
            let mut second = Instant::now();
            let mut refused = false;
            // Nobody else holds the status when the reader is gone.
            while 1 < Arc::strong_count(&status) {
                // Whatever else arrives, a second is a second. But at most one per turn: after the
                // computer slept, the clock may be far ahead although no beat could arrive.
                if SECOND <= second.elapsed() {
                    second = Instant::now();
                    status.add_silent_second();
                }
                let rest = SECOND.saturating_sub(second.elapsed()).max(Duration::from_millis(1));
                let received = udp.socket.set_read_timeout(Some(rest)).and_then(|_| udp.receive_message());
                let msg = match received {
                    Ok(msg) => msg,
                    Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                        log::warn!("skip invalid UDP message: {}", e);
                        continue;
                    }
                    Err(e) => {
                        let mut error = BroadcastMessage::beat(0, false);
                        error.msg = MarketMessage::ErrorMessage(format!("cannot receive from start_proxy: {e}"));
                        let _ = tx.send(error);
                        break;
                    }
                };

                // Nothing follows an error, also no sign of life while its reader is behind.
                if refused {
                    continue;
                }
                if msg.is_beat() {
                    status.sign_proxy(matches!(&msg.msg, MarketMessage::Control(control) if control.status));
                    continue;
                }
                if !msg.filter(&exchange, &category, &symbol) {
                    continue;
                }
                let feed = msg.feed_state();
                if msg.production != Some(production) {
                    // The proxy may have had the market of the other environment before.
                    if feed == Some(FeedState::Ended) {
                        continue;
                    }
                    let error = MarketMessage::ErrorMessage(format!(
                        "start_proxy relays {} of {exchange} {symbol}, but this run needs {}",
                        environment(msg.production), environment(Some(production))));
                    let _ = tx.send(BroadcastMessage { msg: error, ..msg });
                    refused = true;
                    continue;
                }
                status.sign_proxy(true);
                if let Some(state) = feed {
                    status.sign_market(state);
                    continue;
                }
                // The trade can be older than the last state.
                if status.feed() != FeedState::Ended {
                    status.market.sign();
                }
                if matches!(&msg.msg, MarketMessage::Order(order) if !order.is_my_order(&agent_id)) {
                    continue;
                }
                if tx.send(msg).is_err() {
                    break;
                }
            }
        });

        Ok((rx, shared))
    }
}

#[cfg(test)]
mod test_udp {
    use crate::common::init_debug_log;
    use futures::stream::StreamExt;
    use tokio::task::spawn;

    #[test]
    fn send_test2() {
        let sender = super::UdpSender::open();
        let r = sender.send("hello world");

        assert!(r.is_ok());
    }

    /// Every receiver gets every message, in order, even without a network.
    #[test]
    fn all_receivers_get_the_same_messages() {
        use crate::common::MarketMessage;
        use std::time::{Duration, Instant};

        // Other tests send to the same port, so look only at our own messages.
        let exchange = format!("TEST{}", std::process::id());
        let mut receivers = [super::UdpReceiver::open(), super::UdpReceiver::open()];
        let sender = super::UdpSender::open();
        let expected: Vec<String> = (0..10).map(|i| format!("message {i}")).collect();
        for text in &expected {
            sender
                .send_market_message(&exchange, "spot", "BTC/JPY", &MarketMessage::make_message(text))
                .unwrap();
        }

        for receiver in &mut receivers {
            receiver.socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut got = Vec::new();
            while got.len() < expected.len() && Instant::now() < deadline {
                match receiver.receive_message() {
                    Ok(msg) if msg.exchange == exchange => match msg.msg {
                        MarketMessage::Message(text) => got.push(text),
                        other => panic!("unexpected message {other:?}"),
                    },
                    Err(e) if e.kind() != std::io::ErrorKind::InvalidData => panic!("{e}"),
                    _ => {}
                }
            }
            assert_eq!(got, expected);
        }
    }

    #[test]
    fn a_channel_goes_on_with_a_new_proxy_but_not_with_another_environment() {
        use super::BroadcastMessage;
        use crate::common::MarketMessage;
        use std::time::Duration;

        let wait = Duration::from_secs(5);
        for (i, wrong) in [Some(false), None].into_iter().enumerate() {
            // Other tests send to the same port.
            let exchange = format!("ENV{i}-{}", std::process::id());
            let (channel, status) = super::UdpReceiver::open_channel(&exchange, "spot", "A", "", true).unwrap();
            let sender = super::UdpSender::open();
            let send = |production, source, text: &str| sender.send_message(&BroadcastMessage {
                exchange: exchange.clone(), category: "spot".into(), symbol: "A".into(),
                production, source, msg: MarketMessage::make_message(text),
            }).unwrap();
            for proxy in [1, 2] {
                send(Some(true), proxy, "ok");
            }
            for proxy in [1, 2] {
                let message = channel.recv_timeout(wait).unwrap();
                assert_eq!((message.source, message.msg), (proxy, MarketMessage::make_message("ok")));
            }
            assert!(status.proxy.seen() && status.market.seen(), "a trade is a sign too");
            send(wrong, 3, "wrong");
            send(Some(true), 2, "late");
            let MarketMessage::ErrorMessage(error) = channel.recv_timeout(wait).unwrap().msg else { panic!() };
            assert!(error.contains(super::environment(wrong)), "{error}");
            assert!(channel.recv_timeout(wait).is_err(), "nothing follows the error");
        }
        // What versions without the marks send.
        let old = r#"{"exchange":"a","category":"b","symbol":"c","msg":{"Message":"x"}}"#;
        assert_eq!(serde_json::from_str::<BroadcastMessage>(old).unwrap().production, None);
    }

    /// The status does not depend on the reader of the queue, nor on other messages in between.
    #[test]
    fn the_status_counts_the_seconds_without_a_proxy() {
        use super::BroadcastMessage;
        use crate::common::{FeedState, MarketMessage};
        use std::time::{Duration, Instant};

        let until = |done: &dyn Fn() -> bool| {
            let end = Instant::now() + Duration::from_secs(5);
            while !done() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(done());
        };
        let (channel, status) = super::UdpReceiver::open_channel("STATUS", "spot", "A", "", true).unwrap();
        let sender = super::UdpSender::open();
        assert!(!status.proxy.seen());
        sender.send_message(&BroadcastMessage::beat(1, true)).unwrap();
        until(&|| status.proxy.seen() && !status.ended());
        assert!(!status.market.seen());
        let key = |symbol: &str, production| crate::common::FeedKey {
            exchange: "STATUS".into(), category: "spot".into(), symbol: symbol.into(), production };
        // Another market, and the other environment that has ended.
        for (key, state) in [(key("B", true), FeedState::Reconnecting), (key("A", false), FeedState::Ended),
            (key("A", true), FeedState::Connected)] {
            sender.send_message(&BroadcastMessage::feed_beat(1, key, state)).unwrap();
        }
        until(&|| status.market.seen());
        assert_eq!(status.feed(), FeedState::Connected);

        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(3300) {
            sender.send_market_message("OTHER", "spot", "A", &MarketMessage::make_message("x")).unwrap();
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!((3..=4).contains(&status.proxy.silent()) && (3..=4).contains(&status.market.silent()), "{status:?}");
        sender.send_message(&BroadcastMessage::beat(1, false)).unwrap();
        until(&|| status.ended() && status.proxy.silent() == 0);
        sender.send_message(&BroadcastMessage::beat(2, true)).unwrap();
        until(&|| !status.ended());
        // An ended stream is no sign of life.
        sender.send_message(&BroadcastMessage::feed_beat(2, key("A", true), FeedState::Ended)).unwrap();
        until(&|| status.feed() == FeedState::Ended);
        assert!(3 <= status.market.silent());
        // A quiet market of the other environment is refused before its first trade.
        sender.send_message(&BroadcastMessage::feed_beat(2, key("A", false), FeedState::Connected)).unwrap();
        let error = channel.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(error.msg, MarketMessage::ErrorMessage(_)));
    }

    #[tokio::test]
    async fn receive_test3() {
        init_debug_log();

        // receive message
        let mut receiver = super::UdpReceiver::open();
        let mut count = 0;
        spawn({
            async move {
                loop {
                    let msg = receiver.receive();
                    assert!(msg.is_ok());
                    let msg = msg.unwrap();
                    println!("{}:{}", count, msg);

                    if 10 <= count {
                        break;
                    }
                    count += 1;
                }
            }
        });

        let sender = super::UdpSender::open();
        for i in 0..10 {
            let r = sender.send(&format!("hello world {}", i));
            assert!(r.is_ok());
        }
    }

    #[tokio::test]
    async fn test_open_channel() -> anyhow::Result<()> {
        init_debug_log();

        let (receiver, _status) = super::UdpReceiver::open_channel("EXA", "linear", "BCTUSD", "AGENTID", true)?;

        spawn(async move {
            for i in 0..10 {
                let msg = receiver.recv().unwrap();
                println!("{}:{:?}", i, msg);
            }
        });

        let sender = super::UdpSender::open();
        for i in 0..10 {
            let r = sender.send(&format!("hello world {}", i));
            assert!(r.is_ok());
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_receive_stream() -> anyhow::Result<()> {
        init_debug_log();

        let mut udp = super::UdpReceiver::open();

        spawn(async move {
            let receiver = udp.receive_stream("", "", "", "").await;
            let mut r = Box::pin(receiver);
            while let Some(msg) = r.next().await {
                let msg = msg.unwrap();
                println!("{:?}", msg);
            }
        });

        let sender = super::UdpSender::open();
        for i in 0..10 {
            let r = sender.send(&format!("hello world {}", i));
            assert!(r.is_ok());
        }

        Ok(())
    }
}
