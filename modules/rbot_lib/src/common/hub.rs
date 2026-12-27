use once_cell::sync::Lazy;
use std::sync::Mutex;

use super::{MarketMessage, MicroSec, NOW};
use crate::net::BroadcastMessage;

type Deliver = Box<dyn Fn(&BroadcastMessage) -> bool + Send>;

/// How a market stream of this process stands with its exchange. The best comes last.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, serde_derive::Serialize, serde_derive::Deserialize)]
pub enum FeedState {
    /// It will not come back by itself.
    Ended,
    Reconnecting,
    #[default]
    Connected,
}

/// One market in one environment.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FeedKey {
    pub exchange: String,
    pub category: String,
    pub symbol: String,
    pub production: bool,
}

type FeedProbe = Box<dyn Fn() -> FeedState + Send>;

/// Hands public market data to the subscribers in this process.
///
/// Each subscriber has its own unbounded queue, so a slow reader loses nothing and
/// does not affect the others.
#[derive(Default)]
pub struct MarketHub {
    /// Each returns false once its receiver is gone.
    subscribers: Mutex<Vec<Deliver>>,
    /// Every stream opened so far. One that ended stays, until the market is opened again.
    feeds: Mutex<Vec<(FeedKey, FeedProbe)>>,
}

pub static MARKET_HUB: Lazy<MarketHub> = Lazy::new(MarketHub::new);

impl MarketHub {
    pub fn new() -> Self {
        Self::default()
    }

    /// Messages of one market from now on. Empty names match everything.
    pub fn subscribe(
        &self,
        exchange: &str,
        category: &str,
        symbol: &str,
        agent_id: &str,
    ) -> anyhow::Result<crossbeam_channel::Receiver<MarketMessage>> {
        let (exchange, category, symbol, agent_id) =
            (exchange.to_string(), category.to_string(), symbol.to_string(), agent_id.to_string());
        let (tx, rx) = crossbeam_channel::unbounded();
        self.add(Box::new(move |message| {
            let wanted = message.filter(&exchange, &category, &symbol)
                && !matches!(&message.msg, MarketMessage::Order(order) if !order.is_my_order(&agent_id));
            !wanted || tx.send(message.msg.clone()).is_ok()
        }));
        Ok(rx)
    }

    /// Messages of several markets in one queue, in the order they arrived. Each comes with
    /// the index of its market and the local time it was received.
    /// `markets` holds (exchange, category, symbol).
    pub fn subscribe_markets(
        &self,
        markets: Vec<(String, String, String)>,
    ) -> crossbeam_channel::Receiver<(usize, MicroSec, MarketMessage)> {
        let (tx, rx) = crossbeam_channel::unbounded();
        self.add(Box::new(move |message| {
            let index = markets.iter().position(|(exchange, category, symbol)| {
                message.filter(exchange, category, symbol)
            });
            index.is_none_or(|index| tx.send((index, NOW(), message.msg.clone())).is_ok())
        }));
        rx
    }

    pub fn subscribe_all(&self) -> anyhow::Result<crossbeam_channel::Receiver<BroadcastMessage>> {
        let (tx, rx) = crossbeam_channel::unbounded();
        self.add(Box::new(move |message| tx.send(message.clone()).is_ok()));
        Ok(rx)
    }

    fn add(&self, deliver: Deliver) {
        self.subscribers.lock().unwrap().push(deliver);
    }

    /// `probe` tells the state of a new stream from now on, also when its market is gone.
    pub fn add_feed(&self, key: FeedKey, probe: impl Fn() -> FeedState + Send + 'static) {
        let mut feeds = self.feeds.lock().unwrap();
        feeds.retain(|(old, probe)| *old != key || probe() != FeedState::Ended);
        feeds.push((key, Box::new(probe)));
    }

    /// Of all markets opened in this process. If one has several streams, the best counts.
    pub fn feeds(&self) -> std::collections::BTreeMap<FeedKey, FeedState> {
        let mut result = std::collections::BTreeMap::new();
        for (key, probe) in self.feeds.lock().unwrap().iter() {
            let state = result.entry(key.clone()).or_insert(FeedState::Ended);
            *state = probe().max(*state);
        }
        result
    }

    pub fn publish(&self, message: BroadcastMessage) -> anyhow::Result<()> {
        self.subscribers.lock().unwrap().retain(|deliver| deliver(&message));
        Ok(())
    }
}

#[cfg(test)]
mod test_market_hub {
    use super::*;

    fn message(symbol: &str, i: usize) -> BroadcastMessage {
        BroadcastMessage {
            exchange: "a".into(),
            category: "b".into(),
            symbol: symbol.into(),
            production: None,
            source: 0,
            msg: MarketMessage::Message(i.to_string()),
        }
    }

    fn text(message: MarketMessage) -> String {
        match message {
            MarketMessage::Message(text) => text,
            other => panic!("unexpected message type: {other:?}"),
        }
    }

    #[test]
    fn several_markets_share_one_queue_in_arrival_order() {
        let hub = MarketHub::new();
        let key = |symbol: &str| ("a".to_string(), "b".to_string(), symbol.to_string());
        let rx = hub.subscribe_markets(vec![key("c"), key("d")]);
        for (i, symbol) in ["d", "c", "x", "d"].iter().enumerate() {
            hub.publish(message(symbol, i)).unwrap();
        }
        let got: Vec<_> = rx.try_iter().collect();
        assert!(got.windows(2).all(|pair| pair[0].1 <= pair[1].1));
        let got: Vec<_> = got.into_iter().map(|(index, _, msg)| (index, text(msg))).collect();
        assert_eq!(got, [(1, "0".to_string()), (0, "1".to_string()), (1, "3".to_string())]);
        drop(rx);
        hub.publish(message("c", 0)).unwrap();
        assert!(hub.subscribers.lock().unwrap().is_empty());
    }

    #[test]
    fn a_market_is_as_good_as_its_best_stream() {
        use std::sync::{atomic::{AtomicU8, Ordering}, Arc};
        let hub = MarketHub::new();
        let key = |symbol: &str| FeedKey { exchange: "a".into(), category: "b".into(), symbol: symbol.into(), production: true };
        let open = |symbol: &str| {
            let state = Arc::new(AtomicU8::new(2));
            let probe = state.clone();
            hub.add_feed(key(symbol), move || {
                [FeedState::Ended, FeedState::Reconnecting, FeedState::Connected][probe.load(Ordering::SeqCst) as usize]
            });
            move |value| state.store(value, Ordering::SeqCst)
        };
        let states = || hub.feeds().into_values().collect::<Vec<_>>();
        let (first, second) = (open("c"), open("c"));
        let _other = open("d");
        for (one, two, expected) in [(2, 0, FeedState::Connected), (0, 1, FeedState::Reconnecting), (0, 0, FeedState::Ended)] {
            first(one);
            second(two);
            assert_eq!(states(), [expected, FeedState::Connected]);
        }
        let _again = open("c");
        assert_eq!(states(), [FeedState::Connected; 2]);
        assert_eq!(hub.feeds.lock().unwrap().len(), 2, "ended streams are forgotten");
    }

    /// A burst used to overflow a shared buffer, which ended the subscription for good.
    #[test]
    fn a_burst_reaches_a_slow_reader_complete_and_in_order() {
        use std::time::Duration;
        const BURST: usize = 50_000;
        let hub = MarketHub::new();
        let rx = hub.subscribe("a", "b", "c", "").unwrap();
        let all = hub.subscribe_all().unwrap();
        for i in 0..BURST {
            hub.publish(message("c", i)).unwrap();
        }
        for i in 0..BURST {
            let wait = Duration::from_secs(5);
            assert_eq!(text(rx.recv_timeout(wait).expect("lost message")), i.to_string());
            assert_eq!(text(all.recv_timeout(wait).expect("lost message").msg), i.to_string());
        }
        hub.publish(message("c", BURST)).unwrap();
        assert_eq!(text(rx.recv_timeout(Duration::from_secs(5)).expect("closed")), BURST.to_string());
    }

    #[test]
    fn each_subscriber_gets_only_its_market_and_leaves_alone() {
        let hub = MarketHub::new();
        hub.publish(message("c", 0)).unwrap(); // before anyone subscribed
        let first = hub.subscribe("a", "b", "c", "").unwrap();
        let second = hub.subscribe("a", "b", "c", "").unwrap();
        let other = hub.subscribe("a", "b", "d", "").unwrap();
        hub.publish(message("c", 1)).unwrap();
        drop(first);
        hub.publish(message("c", 2)).unwrap();
        assert_eq!(hub.subscribers.lock().unwrap().len(), 2);
        assert_eq!(second.try_iter().map(text).collect::<Vec<_>>(), ["1", "2"]);
        assert!(other.is_empty());
        hub.publish(message("d", 3)).unwrap();
        assert_eq!(other.try_iter().map(text).collect::<Vec<_>>(), ["3"]);
    }

    #[test]
    fn orders_go_only_to_their_agent() {
        let hub = MarketHub::new();
        let mine = hub.subscribe("a", "b", "c", "agent").unwrap();
        let theirs = hub.subscribe("a", "b", "c", "other").unwrap();
        let order = super::super::Order { client_order_id: "agent-1".into(), ..Default::default() };
        assert!(order.is_my_order("agent") && !order.is_my_order("other"));
        hub.publish(BroadcastMessage { msg: MarketMessage::Order(order), ..message("c", 0) }).unwrap();
        assert!(matches!(mine.try_recv(), Ok(MarketMessage::Order(_))));
        assert!(theirs.is_empty());
    }
}
